"""차량별 SQLite 연결 하나로 수집 기록, 전송 대기열, 수신증을 관리한다."""

from __future__ import annotations

import json
import shutil
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from importlib.resources import files
from pathlib import Path

from .mqtt_contract import MAX_BYTES, MAX_RECORDS, STREAMS, Batch, Record, ack_for, canonical, identity


class CapacityError(RuntimeError):
    pass


class StorageFullError(CapacityError):
    """저장 공간 부족으로 전체 트랜잭션이 롤백됐다."""


class TelemetryStore:
    def __init__(
        self,
        path,
        vehicle_id,
        *,
        max_batch_bytes=MAX_BYTES,
        max_pending_bytes=256 * 1024 * 1024,
        retention_ms=60 * 60 * 1000,
        max_ring_bytes=256 * 1024 * 1024,
        max_db_bytes=2 * 1024**3,
    ):
        self.vehicle_id = identity(vehicle_id)
        if (
            not 512 <= max_batch_bytes <= MAX_BYTES
            or min(max_pending_bytes, retention_ms, max_ring_bytes) <= 0
        ):
            raise ValueError("invalid storage bounds")
        if type(max_db_bytes) is not int or max_db_bytes < 256 * 1024:
            raise ValueError("SQLite database limit must be at least 256 KiB")

        self.max_db_bytes = max_db_bytes
        self.max_export_context_bytes = min(max_ring_bytes // 2, max_db_bytes // 8)
        self.max_batch_bytes, self.max_pending_bytes = max_batch_bytes, max_pending_bytes
        self.retention_ms, self.max_ring_bytes = retention_ms, max_ring_bytes

        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        try:
            self.path = Path(self.db.execute("PRAGMA database_list").fetchone()[2])
            self._initialize_database()
            self._bind_vehicle()
        except BaseException:
            self.db.close()
            raise

    def _initialize_database(self):
        page_size = self.db.execute("PRAGMA page_size").fetchone()[0]
        pages = self.max_db_bytes // page_size
        if self.db.execute("PRAGMA page_count").fetchone()[0] > pages:
            raise ValueError("existing database exceeds max_db_bytes; increase the limit")

        self.db.execute(f"PRAGMA max_page_count={pages}")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA wal_autocheckpoint=1000")
        # 사용 중인 WAL은 체크포인트 전까지 이 제한보다 커질 수 있다.
        self.db.execute("PRAGMA journal_size_limit=8388608")

        self.db.executescript(files(__package__).joinpath("schema.sql").read_text(encoding="utf-8"))
        self._upgrade_ring()

    def _upgrade_ring(self):
        columns = {column[1] for column in self.db.execute("PRAGMA table_info(ring)")}
        if "kind" not in columns:
            self.db.execute("ALTER TABLE ring ADD COLUMN kind TEXT NOT NULL DEFAULT 'signal'")
        if "sensor_time_us" not in columns:
            self.db.execute("ALTER TABLE ring ADD COLUMN sensor_time_us INTEGER")
        self.db.execute("CREATE INDEX IF NOT EXISTS ring_sensor_time ON ring(sensor_time_us)")

    def _bind_vehicle(self):
        with self.atomic():
            stored = self.get_meta("vehicle_id")
            if stored and stored != self.vehicle_id:
                raise ValueError("database belongs to another vehicle")
            self.set_meta("vehicle_id", self.vehicle_id)
            self.boot_id = self.get_meta("boot_id") or uuid.uuid4().hex
            self.set_meta("boot_id", self.boot_id)

    @contextmanager
    def atomic(self, *, require_outermost=False):
        """같은 스레드의 중첩 호출은 하나의 트랜잭션에 참여한다. 최상위 호출만 커밋하거나 롤백한다."""
        with self.lock:
            if require_outermost and self.db.in_transaction:
                raise RuntimeError("observation batch must own its transaction")

            nested = self.db.in_transaction
            try:
                if not nested:
                    self.db.execute("BEGIN IMMEDIATE")
                yield
                if not nested:
                    self.db.commit()
            except BaseException as exc:
                if not nested:
                    self.db.rollback()
                    # SQLITE_FULL은 바깥 트랜잭션까지 취소할 수 있어 최상위에서만 변환한다.
                    if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL:
                        raise StorageFullError(
                            "SQLite storage full; free space or raise --max-db-bytes"
                        ) from exc
                raise

    def get_meta(self, key):
        with self.lock:
            row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row[0] if row else None

    def set_meta(self, key, value):
        self.db.execute(
            "INSERT INTO meta(key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE "
            "SET value=excluded.value WHERE meta.value IS NOT excluded.value",
            (key, value),
        )

    def command_receipt(self, command_id: str) -> tuple[bytes, dict] | None:
        with self.lock:
            row = self.db.execute(
                "SELECT command, result FROM receipts WHERE id = ?", (command_id,)
            ).fetchone()
        if row is None:
            return None

        wire, result = row
        return wire, json.loads(result)

    def save_receipt(self, command_id: str, wire: bytes, result: dict) -> None:
        self.db.execute(
            "INSERT INTO receipts (id, command, result) VALUES (?, ?, ?)",
            (command_id, wire, canonical(result)),
        )

    def has_recent_anomaly(self, event_us: int, window_us: int) -> bool:
        return (
            self.db.execute(
                "SELECT 1 FROM raw_anomaly_episodes WHERE event_us > ? AND event_us <= ? LIMIT 1",
                (event_us - window_us, event_us),
            ).fetchone()
            is not None
        )

    def save_anomaly(self, event_us: int, request_id: str) -> None:
        self.db.execute(
            "INSERT INTO raw_anomaly_episodes (event_us, request_id) VALUES (?, ?)",
            (event_us, request_id),
        )

    def anomaly_episodes(self, start_us: int, end_us: int) -> list[dict]:
        with self.lock:
            rows = self.db.execute(
                "SELECT event_us, request_id FROM raw_anomaly_episodes "
                "WHERE event_us >= ? AND event_us < ? ORDER BY event_us",
                (start_us, end_us),
            )
            return [dict(event_us=stamp, request_id=request) for stamp, request in rows]

    def enqueue(self, stream, kind, payload, created_ms, interval_ms=1000):
        if stream not in STREAMS:
            raise ValueError("invalid stream")
        with self.atomic():
            row = self.db.execute("SELECT next_seq FROM counters WHERE stream=?", (stream,)).fetchone()
            seq = row[0] if row else 0
            record = Record(seq, kind, payload, interval_ms)
            if (
                len(Batch.create(self.vehicle_id, self.boot_id, stream, [record]).wire())
                > self.max_batch_bytes
            ):
                raise CapacityError("record exceeds batch limit; raw media belongs in object storage")
            size = self.db.execute("SELECT bytes FROM usage WHERE name='outbox'").fetchone()[0]
            if size + len(payload) > self.max_pending_bytes:
                raise CapacityError("upload outbox full; operator intervention required")
            self.db.execute(
                "INSERT INTO outbox VALUES (?,?,?,?,?,?)",
                (stream, seq, kind, payload, created_ms, interval_ms),
            )
            self.db.execute("INSERT OR REPLACE INTO counters VALUES (?,?)", (stream, seq + 1))
            return seq

    def batch(self, stream):
        """응답을 받기 전에 새 신호가 쌓여도 재전송할 배치의 순번 범위와 바이트는 그대로 유지한다."""
        with self.atomic():
            row = self.db.execute("SELECT wire FROM batches WHERE stream=?", (stream,)).fetchone()
            if row:
                return Batch.parse(row[0], f"fleet/v1/{self.vehicle_id}/up/{stream}")
            rows = self.db.execute(
                "SELECT seq,kind,payload,interval_ms FROM outbox WHERE stream=? ORDER BY seq LIMIT ?",
                (stream, MAX_RECORDS),
            ).fetchall()
            if not rows:
                return None

            batch = self._largest_batch(stream, [Record(*row) for row in rows])
            if batch:
                self.db.execute("INSERT INTO batches VALUES (?,?)", (stream, batch.wire()))
            return batch

    def _largest_batch(self, stream, records):
        candidate = Batch.create(self.vehicle_id, self.boot_id, stream, records)
        if len(candidate.wire()) <= self.max_batch_bytes:
            return candidate

        # 크기를 초과한 경우에만 이진 탐색으로 전송 가능한 가장 긴 접두 구간을 찾는다.
        batch = None
        low, high = 1, len(records) - 1
        while low <= high:
            middle = (low + high) // 2
            candidate = Batch.create(self.vehicle_id, self.boot_id, stream, records[:middle])
            if len(candidate.wire()) <= self.max_batch_bytes:
                batch = candidate
                low = middle + 1
            else:
                high = middle - 1

        return batch

    def acknowledge(self, ack):
        if not isinstance(ack, dict) or ack.get("stream") not in STREAMS:
            return False
        with self.atomic():
            row = self.db.execute("SELECT wire FROM batches WHERE stream=?", (ack["stream"],)).fetchone()
            if not row:
                return False
            batch = Batch.parse(row[0], f"fleet/v1/{self.vehicle_id}/up/{ack['stream']}")
            # 늦게 도착한 이전 배치의 ACK가 현재 배치까지 지우지 않도록 응답 전체를 대조한다.
            if canonical(ack) != canonical(ack_for(batch)):
                return False
            self.db.execute(
                "DELETE FROM outbox WHERE stream=? AND seq BETWEEN ? AND ?",
                (batch.stream, batch.records[0].seq, batch.records[-1].seq),
            )
            self.db.execute("DELETE FROM batches WHERE stream=?", (batch.stream,))
            return True

    def pending(self, stream=None):
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM outbox" + (" WHERE stream=?" if stream else ""),
                (stream,) if stream else (),
            ).fetchone()[0]

    def pending_streams(self):
        with self.lock:
            return {
                row[0]
                for row in self.db.execute(
                    "SELECT c.stream FROM counters c WHERE EXISTS "
                    "(SELECT 1 FROM outbox o WHERE o.stream=c.stream)"
                )
            }

    def record_local(self, payload, now_ms, *, delivery=None, kind="signal", sensor_time_us=None):
        self.record_local_many(((kind, payload, delivery, sensor_time_us),), now_ms)

    def record_local_many(self, records, now_ms):
        """원본은 ring에 한 번만 기록하고 전송을 기다리는 동안에는 행 ID로 참조한다."""
        with self.atomic():
            for kind, payload, delivery, sensor_time_us in records:
                cursor = self.db.execute(
                    "INSERT INTO ring(created_ms,payload,kind,sensor_time_us) VALUES (?,?,?,?)",
                    (now_ms, payload, kind, sensor_time_us),
                )
                if delivery is not None:
                    self.db.execute(
                        "INSERT INTO delivery_pending(ring_id,channel,kind) VALUES (?,?,?)",
                        (cursor.lastrowid, *delivery),
                    )
            self.prune_ring(now_ms)
            size = self.db.execute("SELECT bytes FROM usage WHERE name='ring'").fetchone()[0]
            # 전송이나 영상 내보내기에 쓰일 원본은 남긴다. 지울 행이 없으면 새 입력을 롤백한다.
            while size > self.max_ring_bytes:
                row = self.db.execute(
                    "SELECT id,length(payload) FROM ring "
                    "WHERE id NOT IN (SELECT ring_id FROM history_pending) "
                    "AND id NOT IN (SELECT ring_id FROM delivery_pending) "
                    "AND id NOT IN (SELECT record_id FROM raw_export_context_refs) "
                    "ORDER BY id LIMIT 1"
                ).fetchone()
                if row is None:
                    raise CapacityError(
                        "undelivered records exceed ring budget; restore the previous capacity"
                    )
                self.db.execute("DELETE FROM ring WHERE id=?", (row[0],))
                size -= row[1]

    def prune_ring(self, now_ms):
        with self.atomic():
            self.db.execute(
                "DELETE FROM ring WHERE created_ms<? "
                "AND id NOT IN (SELECT ring_id FROM history_pending) "
                "AND id NOT IN (SELECT ring_id FROM delivery_pending) "
                "AND id NOT IN (SELECT record_id FROM raw_export_context_refs)",
                (now_ms - self.retention_ms,),
            )

    def defer_history(self, start_ms, end_ms):
        """요청 시점에 남아 있는 이력을 고정한다. 겹치는 구간은 같은 행을 한 번만 예약한다."""
        with self.atomic():
            self.db.execute(
                "INSERT OR IGNORE INTO history_pending SELECT id FROM ring "
                "WHERE created_ms BETWEEN ? AND ?",
                (start_ms, end_ms),
            )
            return self.db.execute(
                "SELECT COUNT(*) FROM ring WHERE created_ms BETWEEN ? AND ?", (start_ms, end_ms)
            ).fetchone()[0]

    def deferred_history(self):
        with self.lock:
            return self.db.execute("SELECT COUNT(*) FROM history_pending").fetchone()[0]

    def drain_history(self, limit=MAX_RECORDS):
        if not 1 <= limit <= MAX_RECORDS:
            raise ValueError("invalid history drain limit")
        try:
            return self._drain_history(limit)
        except StorageFullError:
            # 이벤트는 이미 저장됐다. 수신 확인으로 공간을 확보하면 과거 기록 전송을 재시도한다.
            return 0

    def _drain_history(self, limit):
        with self.atomic():
            rows = self.db.execute(
                "SELECT r.id,r.payload,r.created_ms,r.kind FROM ring r "
                "JOIN history_pending p ON p.ring_id=r.id ORDER BY r.id LIMIT ?",
                (limit,),
            ).fetchall()
            moved = 0
            for row_id, payload, timestamp, kind in rows:
                try:
                    self.enqueue("history", kind, payload, timestamp)
                except CapacityError:
                    break
                self.db.execute("DELETE FROM history_pending WHERE ring_id=?", (row_id,))
                moved += 1
            return moved

    def waiting_channels(self) -> list[tuple[str, int]]:
        return self.db.execute(
            """
            SELECT p.channel, MIN(r.created_ms)
            FROM delivery_pending p JOIN ring r ON r.id = p.ring_id
            WHERE p.ready = 0 GROUP BY p.channel
        """
        ).fetchall()

    def keep_local(self, channel: str) -> None:
        self.db.execute("DELETE FROM delivery_pending WHERE channel = ? AND ready = 0", (channel,))

    def release_channel(self, channel: str, interval_ms: int) -> None:
        self.db.execute(
            "UPDATE delivery_pending SET ready = 1, interval_ms = ? WHERE channel = ? AND ready = 0",
            (interval_ms, channel),
        )

    def enqueue_ready(self, limit: int) -> int:
        moved = 0
        with self.atomic():
            rows = self.db.execute(
                """
                SELECT r.id, p.kind, r.payload, r.created_ms, p.interval_ms
                FROM delivery_pending p JOIN ring r ON r.id = p.ring_id
                WHERE p.ready = 1 ORDER BY p.ring_id LIMIT ?
            """,
                (limit,),
            ).fetchall()

            for key, kind, payload, timestamp, interval in rows:
                try:
                    self.enqueue("status", kind, payload, timestamp, interval)
                except CapacityError:
                    # 이미 옮긴 항목은 커밋하고 나머지는 다음 전송 주기에 다시 시도한다.
                    break

                self.db.execute("DELETE FROM delivery_pending WHERE ring_id = ?", (key,))
                moved += 1

        return moved

    def scheduled(self):
        with self.lock:
            return self.db.execute("SELECT COUNT(*) FROM delivery_pending").fetchone()[0]

    def ring_count(self):
        with self.lock:
            return self.db.execute("SELECT COUNT(*) FROM ring").fetchone()[0]

    def storage_stats(self):
        with self.lock:
            page_size = self.db.execute("PRAGMA page_size").fetchone()[0]
            pages = self.db.execute("PRAGMA page_count").fetchone()[0]
            free = self.db.execute("PRAGMA freelist_count").fetchone()[0]
            limit = self.db.execute("PRAGMA max_page_count").fetchone()[0]
            wal = Path(str(self.path) + "-wal")
            try:
                wal_bytes = wal.stat().st_size
            except FileNotFoundError:
                wal_bytes = 0
            return dict(
                database_bytes=pages * page_size,
                reusable_bytes=free * page_size,
                max_database_bytes=limit * page_size,
                wal_bytes=wal_bytes,
                filesystem_free_bytes=shutil.disk_usage(self.path.parent).free,
            )

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
