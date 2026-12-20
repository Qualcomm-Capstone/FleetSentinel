"""저장 공간이 부족해 수집을 멈춰도 명령과 수신 확인은 계속 처리한다."""

import logging
import queue
from collections import deque

from ..mqtt_runtime import EdgePump, edge_receive
from ..telemetry_store import CapacityError, StorageFullError
from ..transmission import TransmissionScheduler

LOG = logging.getLogger(__name__)
INPUT_LIMIT = 128


class EdgeRuntime:
    """한 번에 처리할 입력 수를 제한해 센서가 계속 데이터를 보내도 MQTT 응답을 주기적으로 처리한다."""

    def __init__(self, collector, connection, samples):
        self.collector, self.connection, self.samples = collector, connection, samples
        self.store = collector.store
        self.pump = EdgePump(self.store, connection.publish)
        self.scheduler = TransmissionScheduler(collector)
        self.pending = deque()
        self.blocked = False

    @property
    def unadmitted(self):
        return self.samples.qsize() + len(self.pending)

    def drained(self):
        return (
            not self.unadmitted
            and self.store.pending() == 0
            and self.store.deferred_history() == 0
            and self.store.scheduled() == 0
        )

    def tick(self, now_ms, monotonic_ms):
        # 서버가 저장을 확인한 배치부터 비워 새 신호가 들어갈 공간을 확보한다.
        self._receive_commands_and_acks()
        if self.unadmitted:
            self._flush(now_ms, monotonic_ms)
        self._admit(now_ms, monotonic_ms)
        self._maintain_history(now_ms)
        self._flush(now_ms, monotonic_ms)

    def _receive_commands_and_acks(self):
        try:
            self.connection.drain(lambda t, p: edge_receive(self.collector, self.pump, self.connection, t, p))
        except ConnectionError:
            pass
        except StorageFullError as exc:
            LOG.warning("Command/ACK storage paused: %s; sender must retry", exc)

    def _admit(self, now_ms, monotonic_ms):
        remaining = INPUT_LIMIT
        while remaining:
            if not self.pending:
                self._take_batch(now_ms, remaining)
            if not self.pending:
                return
            urgent = self.pending[0][0].get("anomaly", False)
            try:
                count = self._commit(urgent)
            except CapacityError as exc:
                if not self.blocked:
                    LOG.warning("Sensor admission paused: %s; uploads and ACK processing continue", exc)
                self.blocked = True
                return
            if self.blocked:
                LOG.info("Sensor admission resumed")
                self.blocked = False
            # 커밋된 만큼만 제거한다. 남은 샘플은 처음 수신한 시각과 순서를 유지한 채 다시 시도한다.
            for _ in range(count):
                self.pending.popleft()
            remaining -= count
            if urgent:
                self._send(monotonic_ms)

    def _take_batch(self, now_ms, remaining):
        # 이상 이벤트 뒤의 샘플은 해당 이벤트를 저장한 다음에 읽는다.
        for _ in range(min(self.collector.MAX_OBSERVATION_BATCH, remaining)):
            try:
                item = self.samples.get_nowait()
            except queue.Empty:
                break
            self.pending.append((item, now_ms))
            if item.get("anomaly", False):
                break

    def _commit(self, urgent):
        if urgent:
            item, received_ms = self.pending[0]
            self.collector.observe(item.get("signal", item), now_ms=received_ms, anomaly=True)
            return 1

        batch = [
            (item.get("signal", item), timestamp)
            for item, timestamp in self.pending
            if not item.get("anomaly", False)
        ]
        try:
            self.collector.observe_batch(batch)
            return len(batch)
        except CapacityError:
            # 묶음 전체가 들어가지 않으면 첫 샘플부터 다시 시도한다.
            if len(batch) == 1:
                raise
            self.collector.observe_batch(batch[:1])
            return 1

    def _maintain_history(self, now_ms):
        try:
            self.store.prune_ring(now_ms)
            if not self.blocked:
                self.store.drain_history()
        except StorageFullError as exc:
            LOG.warning("History maintenance paused: %s", exc)

    def _flush(self, wall_ms, monotonic_ms):
        self._schedule(wall_ms)
        self._send(monotonic_ms)

    def _schedule(self, now_ms):
        try:
            self.scheduler.tick(now_ms)
        except StorageFullError as exc:
            LOG.warning("Transmission scheduling paused: %s", exc)

    def _send(self, now_ms):
        if not getattr(self.connection, "online", True):
            # 연결이 복구되면 이전 재시도 시한을 기다리지 않고 미확인 배치부터 보낸다.
            self.pump.next_send.clear()
            return
        try:
            self.pump.tick(now_ms)
        except ConnectionError:
            pass
        except StorageFullError as exc:
            LOG.warning("Upload batch storage paused: %s; existing data retained", exc)
