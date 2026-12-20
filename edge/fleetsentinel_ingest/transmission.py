"""Release durable observations according to upload policy, without resampling.

The pending journal pins each local record until it moves atomically to the
application-ACK outbox. Released cohorts keep draining across byte/count limits
and restarts, even when no further sensor input arrives.
"""
import json

from .live.contract import LIVE_CHANNELS
from .telemetry_store import CapacityError


class TransmissionScheduler:
    def __init__(self, collector):
        self.collector = collector
        self.store = collector.store

    def tick(self, now_ms, limit=128):
        if not 1 <= limit <= 128:
            raise ValueError("invalid transmission work limit")
        policy, store = self.collector.policy, self.store
        with store.atomic():
            channels = store.db.execute(
                "SELECT p.channel,MIN(r.created_ms) FROM delivery_pending p "
                "JOIN ring r ON r.id=p.ring_id WHERE p.ready=0 GROUP BY p.channel").fetchall()
            lease = json.loads(store.get_meta("live_desired") or "{}") if channels else {}
            watching = lease.get("channels") and now_ms < lease["expires_at_ms"]
            for channel, oldest in channels:
                if not policy.selected(channel, now_ms):
                    # Explicitly local-only channels remain in the retention ring.
                    store.db.execute("DELETE FROM delivery_pending WHERE channel=? AND ready=0", (channel,))
                    continue
                interval = policy.interval(now_ms, channel)
                if watching and channel in LIVE_CHANNELS:
                    interval = min(interval, 100)
                if now_ms >= oldest + interval:
                    store.db.execute("UPDATE delivery_pending SET ready=1,interval_ms=? "
                                     "WHERE channel=? AND ready=0", (max(100, interval), channel))
        moved = 0
        # Group only already-durable records: one bounded transaction/fsync per
        # tick, not one per event. No collection wait timer is introduced.
        with store.atomic():
            rows = store.db.execute(
                "SELECT r.id,p.kind,r.payload,r.created_ms,p.interval_ms "
                "FROM delivery_pending p JOIN ring r ON r.id=p.ring_id "
                "WHERE p.ready=1 ORDER BY p.ring_id LIMIT ?", (limit,)).fetchall()
            for key, kind, payload, timestamp, interval in rows:
                try:
                    store.enqueue("status", kind, payload, timestamp, interval)
                except CapacityError:
                    break  # Logical capacity failure happens before any insertion.
                store.db.execute("DELETE FROM delivery_pending WHERE ring_id=?", (key,))
                moved += 1
        return moved



class RawTransmissionScheduler:
    """Rotate already-fsynced raw files on a receive-time timer.

    Recorder byte limits may seal earlier. Acquisition never waits for this timer
    to make a frame durable. Sealing does not authorize an upload: RawStore's
    incident/request selections decide which closed files the uploader may read.
    """
    def __init__(self, collector, recorder, *, min_segment_ms=1000):
        if type(min_segment_ms) is not int or min_segment_ms < 0:
            raise ValueError("raw minimum segment duration must be a nonnegative integer")
        self.collector, self.recorder = collector, recorder
        # Object creation/verification has a fixed cost per file. Bound file churn
        # in live mode, independently of per-frame fsync and signal delivery.
        self.min_segment_ms = min_segment_ms
        self.last_interval = None
        self.file_id = self.opened_ms = None

    def tick(self, now_ms):
        recorder = self.recorder
        interval = self.collector.policy.interval(now_ms, "raw")
        accelerated = self.last_interval is not None and interval < self.last_interval
        self.last_interval = interval
        if recorder._file_id is None:
            self.file_id = self.opened_ms = None
            return
        if recorder._file_id != self.file_id:
            self.file_id, self.opened_ms = recorder._file_id, now_ms
        # An operator acceleration seals the existing local file immediately;
        # subsequent raw objects use the configured minimum collection window.
        if accelerated or now_ms >= self.opened_ms + max(interval, self.min_segment_ms):
            recorder.close()
