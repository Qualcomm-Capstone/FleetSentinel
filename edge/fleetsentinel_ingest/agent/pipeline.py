"""Cooperative telemetry admission, scheduling, MQTT commands and receipts."""

from collections import deque
import logging
import queue

from ..mqtt_runtime import EdgePump, edge_receive
from ..telemetry_store import CapacityError, StorageFullError
from ..transmission import TransmissionScheduler

LOG = logging.getLogger(__name__)
INPUT_LIMIT = 128


class EdgeRuntime:
    """Keep transport/commands alive while bounded sensor admission is paused.

    Uncommitted inputs stay in memory and the bounded input queue backpressures
    stdin. Only successful SQLite admission is durable; upstream adapters must
    retain unaccepted input if they need recovery across process termination.
    """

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
            pass  # Report publishing may fail; the command receipt is durable.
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
            for _ in range(count):
                self.pending.popleft()
            remaining -= count
            if urgent:
                self._send(monotonic_ms)

    def _take_batch(self, now_ms, remaining):
        # The only possible anomaly is the last entry. Never read ahead of it.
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
            # A whole batch may not fit while its first sample does.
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
            # The outbox is durable. Retry immediately when the link returns.
            self.pump.next_send.clear()
            return
        try:
            self.pump.tick(now_ms)
        except ConnectionError:
            pass  # Disconnection must not prevent local collection or admission retries.
        except StorageFullError as exc:
            LOG.warning("Upload batch storage paused: %s; existing data retained", exc)
