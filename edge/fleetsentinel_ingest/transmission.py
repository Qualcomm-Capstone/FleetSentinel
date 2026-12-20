import json

from .live.contract import LIVE_CHANNELS


class TransmissionScheduler:
    """채널의 첫 대기 샘플이 전송 주기를 채우면 그동안 쌓인 샘플을 한꺼번에 전송 대상으로 지정한다."""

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
                # 라이브 화면에 겹쳐 표시할 신호만 더 자주 보내 영상과의 시차를 줄인다.
                if watching and channel in LIVE_CHANNELS:
                    interval = min(interval, 100)

                if now_ms >= oldest + interval:
                    self.store.release_channel(channel, max(100, interval))

        # 이미 전송 대상으로 지정한 신호는 새 입력이 없어도 다음 호출에서 이어서 옮긴다.
        return self.store.enqueue_ready(limit)


class RawTransmissionScheduler:
    """원본 녹화 파일을 닫을 시점을 정한다. 실제 업로드 여부는 클립 요청에 따라 결정된다."""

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
