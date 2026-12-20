"""Replay MCAP files on the vehicle clock with backpressure."""

import logging
import time

from ..agent.worker import BackgroundWorker
from ..clips import recorder
from ..telemetry_store import CapacityError

LOG = logging.getLogger(__name__)


class _ReplayStopped(Exception):
    pass


class RawReplayRuntime(BackgroundWorker):
    """Paced MCAP adapter and raw retention run outside the MQTT owner thread.

    Each source is mapped to current edge time so operator/anomaly windows share
    the recorder's timeline. Source datasets remain read-only. Capacity pressure
    pauses the current message until completed uploads make space reclaimable.
    """

    def __init__(self, store, raw_store, sources=(), *, live=None):
        self.live = live
        self.store, self.raw_store, self.sources = store, raw_store, tuple(sources)
        super().__init__("raw-recorder", timeout=20)

    def _state(self, value):
        with self.store.atomic():
            if self.store.get_meta("raw_replay_state") != value:
                self.store.set_meta("raw_replay_state", value)

    def _preview(self, timestamp_us, topic, data, encoding):
        from ..clips.camera import ENCODING, unpack
        from ..live.sessions import CAMERAS

        camera = topic.rsplit("/", 1)[-1]
        if camera in CAMERAS and encoding in ("image/jpeg", "image/png", ENCODING):
            self.live.offer(camera, timestamp_us, unpack(data) if encoding == ENCODING else data)

    def _work(self):
        try:
            for source in self.sources:
                if source.suffix.lower() != ".mcap":
                    raise ValueError("raw replay accepts only MCAP sources")
                if self.stop_event.is_set():
                    raise _ReplayStopped()
                sink = _ReplayRecorder(self)
                recorder.replay_mcap(source, sink, clock=sink.pace, shift_us=None)
            if self.live:
                self.live.end_source()
            self._state("IDLE")
            while not self.stop_event.is_set():
                self.raw_store.prune()
                self.stop_event.wait(1)
        except _ReplayStopped:
            self._state("STOPPED")
        except Exception:
            LOG.exception("Raw recorder failed; source and selected files are retained")
            self._state("FAILED")


class _ReplayRecorder(recorder.RawRecorder):
    """A source owns its clock and retries only reclaimable capacity errors."""

    def __init__(self, runtime):
        super().__init__(runtime.raw_store)
        self.runtime = runtime
        self.stop = runtime.stop_event

    def pace(self, timestamp_us):
        while not self.stop.is_set():
            now = time.time_ns() // 1000
            self.tick(now)
            self.store.prune(now_us=now)
            delay = (timestamp_us - now) / 1_000_000
            if delay <= 0:
                return
            self.stop.wait(min(delay, 1))
        raise _ReplayStopped()

    def append(self, timestamp_us, topic, data, **kwargs):
        while not self.stop.is_set():
            try:
                super().append(timestamp_us, topic, data, **kwargs)
            except recorder.RecordTooLarge:
                raise
            except CapacityError:
                self.runtime._state("CAPACITY_BLOCKED")
                self.stop.wait(0.5)
                continue
            if self.runtime.live:
                self.runtime._preview(timestamp_us, topic, data, kwargs.get("message_encoding"))
            self.runtime._state("RECORDING")
            return
        raise _ReplayStopped()
