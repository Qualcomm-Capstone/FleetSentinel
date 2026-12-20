from __future__ import annotations

import json
from dataclasses import dataclass

from google.protobuf.message import DecodeError

from ..telemetry_codec import protobuf_row
from .coverage import CAMERA_MAX_GAP_US, scan_camera_ranges
from .recorder import TAIL_BYTES
from .store import RawStore


@dataclass(frozen=True)
class Recording:
    file_id: str
    state: str
    size: int
    metadata: str
    start: int
    end: int
    previous_id: str | None

    @property
    def limit(self) -> int:
        # 녹화 중인 파일 크기에는 아직 쓰지 않은 종료 레코드의 예약 공간이 포함돼 있다.
        return self.size - TAIL_BYTES if self.state == "OPEN" else self.size

    def snapshot(self) -> str:
        return json.dumps(
            dict(
                json.loads(self.metadata),
                start_us=self.start,
                end_us=self.end,
                file_id=self.file_id,
                previous_file_id=self.previous_id,
            )
        )


class ExportStore:
    """내보내기 요청을 수락할 때 원본 파일의 읽기 범위와 함께 담을 신호의 행 ID를 고정한다."""

    def __init__(self, raw: RawStore):
        self.raw = raw
        self.root = str(raw.root)
        self.store = raw.telemetry
        self.db = raw.db

    def upgrade_snapshots(self):
        with self.store.lock:
            missing_times = self.db.execute(
                "SELECT id, kind, payload FROM ring WHERE sensor_time_us IS NULL"
            ).fetchall()
            missing_ranges = self.db.execute(
                """
                SELECT i.request_id, i.file_id, i.limit_bytes, i.metadata
                FROM raw_export_inputs i JOIN raw_exports e ON e.id = i.request_id
                WHERE e.root = ? AND json_type(i.metadata, '$.camera_ranges') IS NULL
            """,
                (self.root,),
            ).fetchall()

        if missing_times:
            with self.store.atomic():
                for record, kind, payload in missing_times:
                    try:
                        stamp = protobuf_row(kind, payload)["sensor_time"]
                    except (KeyError, ValueError, EOFError, IndexError, DecodeError):
                        stamp = -1
                    self.db.execute("UPDATE ring SET sensor_time_us = ? WHERE id = ?", (stamp, record))

        for request, file_id, limit, metadata in missing_ranges:
            # 녹화가 계속됐더라도 요청을 수락한 시점의 파일 길이까지만 복구한다.
            item = json.loads(metadata)
            with self.raw.open_snapshot(file_id) as source:
                item["camera_ranges"] = scan_camera_ranges(source, limit)

            with self.store.atomic():
                self.db.execute(
                    """
                    UPDATE raw_export_inputs SET metadata = ? WHERE request_id = ? AND file_id = ?
                """,
                    (json.dumps(item, sort_keys=True), request, file_id),
                )

    def create(self, request, mode, camera, start, end) -> bool:
        params = self.root, mode, camera, start, end
        prior = self.db.execute(
            "SELECT root, mode, camera, start_us, end_us FROM raw_exports WHERE id = ?", (request,)
        ).fetchone()
        if prior is not None:
            if prior != params:
                raise ValueError("export request id reused")
            return False

        self.db.execute(
            """
            INSERT INTO raw_exports (id, root, mode, camera, start_us, end_us, state, context)
            VALUES (?, ?, ?, ?, ?, ?, 'QUEUED', '{}')
        """,
            (request, *params),
        )
        return True

    def recordings(self, start: int, end: int) -> list[Recording]:
        # 삭제되거나 유실된 파일도 순서 계산에 포함해야 누락 구간을 이어 붙이지 않는다.
        rows = self.db.execute(
            """
            WITH originals AS (
                SELECT *, LAG(id) OVER scene AS previous_id, LEAD(t_start_us) OVER scene AS next_start
                FROM raw_files WHERE root = ? AND json_extract(metadata, '$.export_request') IS NULL
                WINDOW scene AS (PARTITION BY json_extract(metadata, '$.scene_id') ORDER BY t_start_us, id)
            ), coverage AS (
                SELECT *, CASE WHEN state = 'CLOSED' AND next_start - t_end_us <= ?
                    THEN MAX(t_end_us, next_start) ELSE t_end_us END AS coverage_end
                FROM originals
            )
            SELECT id, state, size_bytes, metadata, t_start_us, coverage_end, previous_id FROM coverage
            WHERE state IN ('OPEN', 'CLOSED') AND t_start_us < ? AND coverage_end > ?
            ORDER BY t_start_us, id
        """,
            (self.root, CAMERA_MAX_GAP_US, end, start),
        )
        return [Recording(*row) for row in rows]

    def context_candidates(self, start, end):
        return self.db.execute(
            """
            SELECT id, kind, payload, sensor_time_us FROM ring
            WHERE sensor_time_us >= ? AND sensor_time_us < ? AND kind IN ('signal', 'perception')
            ORDER BY sensor_time_us, id
        """,
            (start, end),
        )

    def context_capacity_error(self, records, metadata_bytes):
        sizes = dict(
            self.db.execute(
                """
            SELECT id, length(payload) FROM ring
            WHERE EXISTS(SELECT 1 FROM raw_export_context_refs WHERE record_id = ring.id)
        """
            )
        )
        sizes.update(records)
        if sum(sizes.values()) > self.store.max_export_context_bytes:
            return "CONTEXT_CAPACITY"

        used = self.db.execute(
            """
            SELECT (page_count - freelist_count) * page_size
            FROM pragma_page_count, pragma_freelist_count, pragma_page_size
        """
        ).fetchone()[0]
        # 일반 수집과 수신 확인에 필요한 공간을 남긴다.
        headroom = max(64 * 1024, self.store.max_db_bytes // 4)
        required = metadata_bytes + len(records) * 256 + 32768
        if used + required > self.store.max_db_bytes - headroom:
            return "METADATA_CAPACITY"
        return None

    def reject(self, request, reason):
        self.db.execute(
            "UPDATE raw_exports SET state = 'REJECTED', error = ? WHERE id = ?", (reason, request)
        )

    def pin(self, request, context, recordings, records, output_bytes):
        if output_bytes is not None:
            self.db.execute(
                "INSERT INTO raw_export_reservations (request_id, root, bytes) VALUES (?, ?, ?)",
                (request, self.root, output_bytes),
            )
        self.db.execute("UPDATE raw_exports SET context = ? WHERE id = ?", (context, request))
        self.db.executemany(
            """
            INSERT INTO raw_export_inputs (request_id, file_id, limit_bytes, metadata) VALUES (?, ?, ?, ?)
        """,
            ((request, f.file_id, f.limit, f.snapshot()) for f in recordings if f.limit > 0),
        )
        self.db.executemany(
            "INSERT INTO raw_export_context_refs (request_id, record_id) VALUES (?, ?)",
            ((request, record) for record, _ in records),
        )

    def retry(self, request):
        with self.store.atomic():
            if self.details(request) is None:
                raise ValueError("unknown export request")
            self.db.execute(
                """
                UPDATE raw_exports SET state = 'QUEUED', error = NULL
                WHERE id = ? AND root = ? AND state = 'FAILED'
            """,
                (request, self.root),
            )

    def details(self, request):
        return self.db.execute(
            """
            SELECT mode, camera, start_us, end_us, state, error FROM raw_exports WHERE id = ? AND root = ?
        """,
            (request, self.root),
        ).fetchone()

    def outputs(self, request):
        # 보존 기한이 지나 로컬 파일이 삭제돼도 서버 수신증은 유효하다.
        return self.db.execute(
            """
            SELECT id, receipt, metadata FROM raw_files
            WHERE root = ? AND (state != 'DELETED' OR receipt IS NOT NULL)
                AND json_extract(metadata, '$.export_request') = ?
        """,
            (self.root, request),
        ).fetchall()

    def inputs(self, request):
        with self.store.lock:
            return self.db.execute(
                """
                SELECT file_id, limit_bytes, metadata FROM raw_export_inputs WHERE request_id = ?
                ORDER BY json_extract(metadata, '$.start_us'), file_id
            """,
                (request,),
            ).fetchall()

    def snapshots(self, request):
        return [json.loads(metadata) for _, _, metadata in self.inputs(request)]

    def context(self, request):
        with self.store.lock:
            return self.db.execute(
                """
                SELECT kind, payload FROM raw_export_context WHERE request_id = ?
                UNION ALL
                SELECT r.kind, r.payload FROM ring r JOIN raw_export_context_refs x ON x.record_id = r.id
                WHERE x.request_id = ?
            """,
                (request, request),
            ).fetchall()

    def discard_partial_outputs(self, request):
        with self.store.atomic():
            files = self.db.execute(
                """
                SELECT id, receipt FROM raw_files WHERE root = ? AND state != 'DELETED'
                AND json_extract(metadata, '$.export_request') = ?
            """,
                (self.root, request),
            ).fetchall()
            if any(receipt for _, receipt in files):
                raise ValueError("cannot replace a completed export")

            for file_id, _ in files:
                self.db.execute("DELETE FROM raw_selections WHERE file_id = ?", (file_id,))
                self.db.execute("UPDATE raw_files SET state = 'DELETING' WHERE id = ?", (file_id,))

        for file_id, _ in files:
            self.raw._finish_delete(file_id)

    def next_job(self):
        """재시작 시 PACKAGING에 머문 요청도 다시 꺼내 기존 원본으로 출력을 재생성한다."""
        with self.store.lock:
            return self.db.execute(
                """
                SELECT id, mode, camera, start_us, end_us, context FROM raw_exports
                WHERE root = ? AND state IN ('QUEUED', 'PACKAGING') ORDER BY rowid LIMIT 1
            """,
                (self.root,),
            ).fetchone()

    def start(self, request):
        with self.store.atomic():
            self.db.execute("UPDATE raw_exports SET state = 'PACKAGING' WHERE id = ?", (request,))

    def finish(self, request):
        with self.store.atomic():
            self.db.execute("UPDATE raw_exports SET state = 'READY', error = NULL WHERE id = ?", (request,))
            self.db.execute("DELETE FROM raw_export_inputs WHERE request_id = ?", (request,))
            self.db.execute("DELETE FROM raw_export_context WHERE request_id = ?", (request,))
            self.db.execute("DELETE FROM raw_export_context_refs WHERE request_id = ?", (request,))
            self.db.execute("DELETE FROM raw_export_reservations WHERE request_id = ?", (request,))

    def fail(self, request, error):
        """재시도할 수 있도록 원본 보호와 출력 공간 예약을 유지한다."""
        with self.store.atomic():
            self.db.execute(
                "UPDATE raw_exports SET state = 'FAILED', error = ? WHERE id = ?", (error, request)
            )

    def has_pending(self) -> bool:
        """거절된 요청은 제외한다. READY 상태라도 모든 출력 파일의 수신증이 있어야 전송이 끝난 것으로 본다."""
        with self.store.lock:
            return (
                self.db.execute(
                    """
                WITH outputs AS (
                    SELECT json_extract(metadata, '$.export_request') AS request_id,
                           COUNT(*) AS total, COUNT(NULLIF(receipt, '')) AS confirmed
                    FROM raw_files WHERE root = ? AND (state != 'DELETED' OR receipt IS NOT NULL)
                        AND json_extract(metadata, '$.export_request') IS NOT NULL
                    GROUP BY request_id
                )
                SELECT 1 FROM raw_exports e LEFT JOIN outputs o ON o.request_id = e.id
                WHERE e.root = ? AND e.state != 'REJECTED'
                    AND (e.state != 'READY' OR o.total IS NULL OR o.confirmed < o.total)
                LIMIT 1
            """,
                    (self.root, self.root),
                ).fetchone()
                is not None
            )
