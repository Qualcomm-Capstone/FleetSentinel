import json

from .live.contract import LIVE_CHANNELS


class TransmissionScheduler:
    def __init__(self, collector):
        self.collector = collector
        self.store = collector.store

    def tick(self, now_ms, limit=128):
        if not 1 <= limit <= 128:
            raise ValueError("invalid transmission work limit")

        policy = self.collector.policy
        with self.store.atomic():
            channels = self.store.waiting_channels()
            lease = json.loads(self.store.get_meta("live_desired") or "{}") if channels else {}
            watching = lease.get("channels") and now_ms < lease["expires_at_ms"]

            for channel, oldest in channels:
                if not policy.selected(channel, now_ms):
                    self.store.keep_local(channel)
                    continue

                interval = policy.interval(now_ms, channel)
                if watching and channel in LIVE_CHANNELS:
                    interval = min(interval, 100)

                if now_ms >= oldest + interval:
                    self.store.release_channel(channel, max(100, interval))

        return self.store.enqueue_ready(limit)


class RawTransmissionScheduler:
    def __init__(self, collector, recorder, *, min_segment_ms=1000):
        if type(min_segment_ms) is not int or min_segment_ms < 0:
            raise ValueError("raw minimum segment duration must be a nonnegative integer")
        self.collector, self.recorder = collector, recorder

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
        # 전송 주기가 짧아질 때만 현재 파일을 즉시 닫고 이후부터 최소 녹화 시간을 적용한다.
        if accelerated or now_ms >= self.opened_ms + max(interval, self.min_segment_ms):
            recorder.close()
