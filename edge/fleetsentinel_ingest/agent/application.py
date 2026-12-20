import logging
import queue
import time
from contextlib import ExitStack, contextmanager
from threading import Thread

from ..collection_policy import Collector
from ..mqtt_runtime import Connection
from ..receivers.mcap import RawReplayRuntime
from ..telemetry_store import TelemetryStore
from .config import AgentConfig
from .ownership import exclusive_owner
from .pipeline import INPUT_LIMIT, EdgeRuntime
from .worker import BackgroundWorker


def _release_after_exit(workers, storage):
    # 종료가 지연된 작업자가 DB를 사용 중일 수 있어 소유권을 유지한다.
    with storage:
        for worker in workers:
            worker.wait()


class OfflineConnection:
    online = False

    def drain(self, callback):
        pass

    def publish(self, topic, payload):
        raise ConnectionError("offline recording")


class EdgeAgent:
    """차량 한 대의 저장소와 MQTT 연결을 열고 녹화·업로드·라이브 작업을 함께 관리한다."""

    def __init__(self, config: AgentConfig):
        self.config = config
        self.raw = self.uploader = self.exports = self.live = self.replay = None
        self._workers: list[BackgroundWorker] = []
        self._shutdown = ExitStack()
        self._closed = False
        self._started = False

    @classmethod
    @contextmanager
    def open(cls, config: AgentConfig, *, source_context=None, capture_end_us=None, start=True):
        agent = cls(config)
        # 초기화 도중 실패해도 백그라운드 작업을 먼저 멈추고 마지막에 DB를 닫는다.
        with ExitStack() as storage:
            try:
                with agent._shutdown:
                    agent._assemble(storage, source_context, capture_end_us)
                    if start:
                        agent.start()
                    yield agent
            finally:
                agent._closed = True
                agent._started = False
                agent._defer_storage_if_busy(storage)

    def _defer_storage_if_busy(self, storage):
        active = [worker for worker in self._workers if worker.alive]
        if active:
            Thread(
                target=_release_after_exit,
                args=(active, storage.pop_all()),
                name="edge-storage-release",
                daemon=True,
            ).start()

    def _assemble(self, storage, source_context, capture_end_us):
        cfg = self.config
        path = cfg.database.resolve()
        storage.enter_context(exclusive_owner(path, "database"))
        self.store = storage.enter_context(
            TelemetryStore(
                path,
                cfg.vehicle,
                retention_ms=cfg.retention_ms,
                max_pending_bytes=cfg.max_pending_bytes,
                max_db_bytes=cfg.max_db_bytes,
            )
        )
        if cfg.raw:
            self._open_raw(cfg.raw)
        self.connection = OfflineConnection()
        if cfg.mqtt:
            mqtt = cfg.mqtt
            topics = [f"fleet/v1/{cfg.vehicle}/{suffix}" for suffix in ("ack/+", "command")]
            if cfg.raw:
                topics.append(f"fleet/v1/{cfg.vehicle}/clip/response")
            self.connection = Connection(
                mqtt.client_id or cfg.vehicle, mqtt.host, mqtt.port, mqtt.ca, mqtt.cert, mqtt.key, topics
            )
            self._shutdown.callback(self.connection.close)
            if cfg.raw and cfg.raw.upload:
                self._configure_upload(cfg.raw)
        self.collector = Collector(self.store, cfg.policy, raw_store=self.raw, clip_uploader=self.uploader)
        self.runtime = EdgeRuntime(self.collector, self.connection, queue.Queue(maxsize=INPUT_LIMIT))
        if cfg.live:
            self._configure_live(cfg.live, source_context, capture_end_us)
        if cfg.raw and cfg.raw.sources is not None:
            self.replay = self._own(RawReplayRuntime(self.store, self.raw, cfg.raw.sources, live=self.live))

    def _own(self, worker):
        # ExitStack은 등록의 역순으로 정리하므로 MQTT 연결보다 작업 스레드가 먼저 종료 요청을 받는다.
        self._shutdown.callback(worker.close)
        self._workers.append(worker)
        return worker

    def _open_raw(self, raw):
        from ..clips.store import RawStore

        if raw.legacy_wal:
            from ..clips.upload_guard import require_drained_legacy_uploads

            require_drained_legacy_uploads(raw.legacy_wal)
        self.raw = RawStore(
            self.store,
            raw.root,
            max_bytes=raw.max_bytes,
            retention_us=raw.retention_us,
            incident_max_bytes="auto" if raw.incident_max_bytes is None else raw.incident_max_bytes,
        )

        # 전체 업로드 모드에서 쌓인 파일을 새 요청으로 오인해 전송하지 않도록 한다.
        if self.raw.has_pending_continuous_uploads():
            raise ValueError("state contains legacy continuous raw uploads; use a new --state-dir")

    def _configure_upload(self, raw):
        from ..clips.mqtt import MqttClipTransport
        from ..clips.upload import ClipUploader

        options = {} if raw.rate_bytes is None else {"rate_bytes": raw.rate_bytes}
        transport = MqttClipTransport(
            self.connection, self.config.vehicle, object_ca=raw.object_ca, **options
        )
        self.uploader = self._own(ClipUploader(self.store, self.raw, transport))
        if raw.retry_failed:
            logging.info("Requeued %d failed raw uploads", self.uploader.retry_failed())

    def _configure_live(self, live, source_context, capture_end_us):
        from ..live.media import LiveEdge

        if live.exports:
            from ..clips.exports import RawExports

            self.exports = self._own(
                RawExports(self.raw, source_context=source_context, capture_end_us=capture_end_us)
            )
            self.collector.raw_exports = self.exports
        self.live = self._own(
            LiveEdge(
                self.store,
                live.media_url,
                publish=self.connection.publish,
                signaling_url=live.signaling_url,
                transport=self.uploader.transport if self.uploader else None,
                source_clock=live.source_clock,
                encoder_backend=live.encoder_backend,
            )
        )
        self.collector.live_edge = self.live

    def start(self):
        if self._closed or self._started:
            raise RuntimeError("edge agent already started or closed")
        if self.config.mqtt:
            self.connection.start()
        for worker in self._workers:
            worker.start()
        self._started = True

    def close(self):
        self._closed = True
        self._started = False
        self._shutdown.close()

    def uploads_pending(self):
        return bool(self.exports and self.exports.pending()) or bool(
            self.uploader and self.raw.pending_files()
        )

    def drained(self):
        return self.runtime.drained() and not self.uploads_pending()

    def tick(self, wall_ms=None, monotonic_ms=None):
        """정책의 만료 시각은 차량 시계로, 재전송 대기 시간은 단조 시계로 판단한다."""
        if not self._started:
            raise RuntimeError("edge agent has not started")

        for component in self._workers:
            if not component.alive:
                raise RuntimeError(f"{type(component).__name__} worker stopped unexpectedly")
        self.runtime.tick(
            int(time.time() * 1000) if wall_ms is None else wall_ms,
            time.monotonic_ns() // 1_000_000 if monotonic_ms is None else monotonic_ms,
        )
