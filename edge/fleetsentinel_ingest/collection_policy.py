"""수집 주기는 수신 시각으로 판단하고 원본 타임스탬프는 유지한다."""

from __future__ import annotations

import json
import math
import time
from dataclasses import asdict, dataclass, field, replace

from .control import vehicle
from .mqtt_contract import canonical, identity
from .telemetry_codec import encode_perception, encode_signal

ANOMALY_POST_US = 20_000_000
MAX_ANOMALY_US = (2**63 - 1) - ANOMALY_POST_US


@dataclass(frozen=True)
class Policy:
    delivery_mode: str = "batch"
    version: int = 0
    normal_ms: int = 500
    min_ms: int = 100
    focus_ms: int = 100
    focus_until_ms: int = 0
    channels: tuple[str, ...] = ("ego_pose", "fleet_status")
    focus_channels: tuple[str, ...] = ()
    channel_intervals_ms: dict[str, int] = field(default_factory=dict)
    thresholds: dict[str, float] = field(default_factory=lambda: {"speed_mps": 2.0, "battery_pct": 5.0})
    history_ms: int = 30000
    anomaly_focus_ms: int = 30000

    def __post_init__(self):
        if self.delivery_mode not in ("batch", "sampled"):
            raise ValueError("delivery_mode must be batch or sampled")
        if any(
            type(v) is not int
            for v in (
                self.version,
                self.normal_ms,
                self.min_ms,
                self.focus_ms,
                self.focus_until_ms,
                self.history_ms,
                self.anomaly_focus_ms,
            )
        ):
            raise ValueError("policy times/version must be integers")
        if self.version < 0 or self.focus_until_ms < 0:
            raise ValueError("negative policy version/focus time")
        if (
            not 100 <= self.normal_ms <= 60000
            or not 0 <= self.focus_ms <= self.normal_ms
            or not 100 <= self.min_ms <= self.normal_ms
        ):
            raise ValueError("invalid reporting interval")
        if not 0 <= self.history_ms <= 3600000 or not 0 < self.anomaly_focus_ms <= 300000:
            raise ValueError("history/focus exceeds policy bounds")
        self._validate_channels()

    def _validate_channels(self):
        if (
            not isinstance(self.channels, (list, tuple))
            or not isinstance(self.focus_channels, (list, tuple))
            or not self.channels
            or len(self.channels) + len(self.focus_channels) > 32
            or any(not isinstance(c, str) or not c.strip() for c in (*self.channels, *self.focus_channels))
        ):
            raise ValueError("invalid selected channels")
        for mapping in (self.channel_intervals_ms, self.thresholds):
            if not isinstance(mapping, dict) or any(not isinstance(k, str) or not k.strip() for k in mapping):
                raise ValueError("policy channel intervals/thresholds must be objects with signal names")
        if any(type(v) is not int or not 100 <= v <= 60000 for v in self.channel_intervals_ms.values()):
            raise ValueError("invalid per-channel reporting interval")
        try:
            invalid = any(
                type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in self.thresholds.values()
            )
        except OverflowError:
            invalid = True
        if invalid:
            raise ValueError("invalid change threshold")

    @classmethod
    def from_command(cls, command):
        if not isinstance(command.get("policy"), dict):
            raise ValueError("policy must be an object")
        version = command.get("version")
        if type(version) is not int or version <= 0:
            raise ValueError("policy version must be a positive integer")
        try:
            policy = cls(**(command["policy"] | {"version": version}))
        except TypeError as exc:
            raise ValueError("unknown policy fields") from exc
        if policy.focus_until_ms > command["expires_at_ms"]:
            raise ValueError("focus outlives command")
        return policy

    def interval(self, now_ms, channel=None):
        normal = self.channel_intervals_ms.get(channel, self.normal_ms)
        focused = (
            not self.focus_channels
            or "*" in self.focus_channels
            or channel is None
            or channel in self.focus_channels
        )
        return min(normal, self.focus_ms) if now_ms < self.focus_until_ms and focused else normal

    def selected(self, channel, now_ms):
        return (
            "*" in self.channels
            or channel in self.channels
            or (
                now_ms < self.focus_until_ms
                and ("*" in self.focus_channels or channel in self.focus_channels)
            )
        )


@dataclass(frozen=True)
class ReportedSample:
    received_ms: int
    row: dict
    interval_ms: int

    def changed(self, row, thresholds) -> bool:
        if row["values_str"] != self.row["values_str"]:
            return True

        values = row["values_num"]
        previous = self.row["values_num"]
        return any(
            name in values and abs(values[name] - previous.get(name, 0)) >= threshold
            for name, threshold in thresholds.items()
        )


class Collector:
    """센서 신호를 로컬에 보존하고 수집 정책에 따라 서버로 보낼 신호를 선택한다."""

    MAX_OBSERVATION_BATCH = 32

    def __init__(self, store, policy=None, clock=None, *, raw_store=None, clip_uploader=None, live_edge=None):
        self.store = store
        self.raw_store, self.clip_uploader = raw_store, clip_uploader
        self.live_edge = live_edge
        self.raw_exports = None
        self.clock = clock or (lambda: int(time.time() * 1000))

        saved = store.get_meta("policy")
        self._policy = Policy(**json.loads(saved)) if saved else (policy or Policy())
        if saved is None:
            with store.atomic():
                store.set_meta("policy", json.dumps(asdict(self._policy)))

        self.anomaly_until_ms = int(store.get_meta("anomaly_until_ms") or 0)
        self.last: dict[str, ReportedSample] = {}

    @property
    def policy(self):
        # 관제의 집중 수집과 차량의 이상 감지는 독립적으로 만료된다. 둘 중 더 늦은 시각까지 집중 수집한다.
        if self.anomaly_until_ms > self._policy.focus_until_ms:
            return replace(self._policy, focus_until_ms=self.anomaly_until_ms)
        return self._policy

    def observe(self, row, *, now_ms=None, anomaly=False):
        now = self.clock() if now_ms is None else now_ms
        event_us = row.get("sensor_time")
        if anomaly and (type(event_us) is not int or not 0 <= event_us <= MAX_ANOMALY_US):
            raise ValueError("anomaly sensor_time must be nonnegative integer microseconds")

        payload = encode_signal(row)
        if anomaly:
            self._record_anomaly(payload, event_us, now)
            return "event"

        channel = row["channel"]
        policy = self.policy
        # 배치 모드는 채널별로 쌓인 신호를 함께 보낸다. 샘플링 모드는 입력마다 전송 여부를 결정한다.
        if policy.delivery_mode == "batch":
            self.store.record_local(payload, now, delivery=(channel, "signal"), sensor_time_us=event_us)
            return None

        with self.store.atomic():
            self.store.record_local(payload, now, sensor_time_us=event_us)
            interval = policy.interval(now, channel)
            if not self._report_due(policy, row, now, interval):
                return None

            self.store.enqueue("status", "signal", payload, now, max(100, interval))

        self.last[channel] = ReportedSample(now, row, interval)
        return "status"

    def _report_due(self, policy, row, now, interval) -> bool:
        channel = row["channel"]
        if not policy.selected(channel, now):
            return False

        previous = self.last.get(channel)
        if previous is None or previous.interval_ms != interval:
            return True

        elapsed = now - previous.received_ms
        return elapsed >= interval or (elapsed >= policy.min_ms and previous.changed(row, policy.thresholds))

    def _record_anomaly(self, payload, event_us, now):
        policy = self.policy
        until = max(self.anomaly_until_ms, now + policy.anomaly_focus_ms)

        with self.store.atomic():
            self.store.record_local(payload, now, sensor_time_us=event_us)
            self.store.enqueue("event", "signal", payload, now, max(100, policy.focus_ms))
            # 이상 신호가 연달아 들어와도 직전 이력은 집중 수집을 시작할 때 한 번만 예약한다.
            if self.anomaly_until_ms <= now:
                self.store.defer_history(now - policy.history_ms, now)

            # 지연 도착한 이벤트도 원래 영상 구간을 찾도록 센서 시각으로 중복을 판별한다.
            if self.raw_store is not None and not self.store.has_recent_anomaly(event_us, ANOMALY_POST_US):
                request_id = f"anomaly-{self.store.boot_id}-{event_us}"
                self.raw_store.anomaly(request_id, event_us, now_us=now * 1000)
                self.store.save_anomaly(event_us, request_id)

            self.store.set_meta("anomaly_until_ms", str(until))

        # 과거 기록 전송에 실패해도 방금 저장한 이벤트는 유지한다.
        self.anomaly_until_ms = until
        self.store.drain_history()

    def observe_perception(self, row, *, now_ms=None):
        now = self.clock() if now_ms is None else now_ms
        self.store.record_local(
            encode_perception(row),
            now,
            kind="perception",
            delivery=("perception", "perception"),
            sensor_time_us=row["sensor_time"],
        )

    def journal_observations(self, observations, now_ms):
        if self.policy.delivery_mode != "batch" or not 1 <= len(observations) <= self.MAX_OBSERVATION_BATCH:
            raise ValueError("expected a bounded batch of journal observations")
        records = []
        for kind, row in observations:
            if kind == "signal":
                channel, payload = row["channel"], encode_signal(row)
            elif kind == "perception":
                channel, payload = "perception", encode_perception(row)
            else:
                raise ValueError("unknown observation kind")
            records.append((kind, payload, (channel, kind), row["sensor_time"]))
        self.store.record_local_many(records, now_ms)

    def observe_batch(self, observations):
        """저장 실패 시 이번 묶음의 전송 시점도 함께 되돌린다."""

        if not 1 <= len(observations) <= self.MAX_OBSERVATION_BATCH:
            raise ValueError("invalid observation batch size")
        with self.store.lock:
            previous = self.last.copy()
            try:
                with self.store.atomic(require_outermost=True):
                    for row, received_ms in observations:
                        self.observe(row, now_ms=received_ms)
            except BaseException:
                self.last = previous
                raise

    def diagnostics(self):
        result = dict(
            pending_records=self.store.pending(),
            storage=self.store.storage_stats(),
            deferred_history_records=self.store.deferred_history(),
            scheduled_records=self.store.scheduled(),
            operator_focus_until_ms=self._policy.focus_until_ms,
            anomaly_focus_until_ms=self.anomaly_until_ms,
            policy_version=self.policy.version,
        )
        if self.live_edge is not None:
            result["live"] = self.live_edge.status()
        if self.raw_store is not None:
            result["raw"] = self.raw_store.diagnostics()
            result["raw_replay_state"] = self.store.get_meta("raw_replay_state")
        if self.clip_uploader is not None:
            result["clip_upload_states"] = self.clip_uploader.diagnostics()
        return result

    def command(self, command):
        """같은 명령이 다시 오면 저장한 응답을 돌려준다. 명령 ID가 같아도 내용이 다르면 거절한다."""
        now = self.clock()
        try:
            command_id = identity(command["command_id"])
            wire = canonical(command)
            if len(wire) > 8192 or command["vehicle_id"] != self.store.vehicle_id:
                raise ValueError("command identity/size mismatch")
        except (ValueError, KeyError, TypeError):
            return {"status": "rejected", "reason": "invalid command"}

        result = dict(command_id=command_id, vehicle_id=self.store.vehicle_id, status="applied")
        with self.store.atomic():
            prior = self.store.command_receipt(command_id)
            if prior is not None:
                original, receipt = prior
                if original != wire:
                    return result | {"status": "rejected", "reason": "id reused"}
                return receipt

            try:
                updated = self._apply_command(command, now, result)
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                result.update(status="rejected", reason=str(exc))
                updated = None

            # 변경 사항과 응답을 함께 커밋해 재시작 후 같은 명령이 두 번 적용되는 것을 막는다.
            self.store.save_receipt(command_id, wire, result)

        if updated:
            self._policy = updated
            self.last.clear()
        return result

    def _apply_command(self, command, now, result):
        expires = command["expires_at_ms"]
        if type(expires) is not int or expires <= now:
            result["status"] = "expired"
        elif expires > now + 300000:
            raise ValueError("command lifetime exceeds five minutes")
        elif command["type"] == "collection_policy":
            version = command["version"]
            if type(version) is not int or version <= self.policy.version:
                raise ValueError("stale policy version")
            updated = Policy.from_command(command)
            self.store.set_meta("policy", json.dumps(asdict(updated)))
            result["version"] = version
            return updated
        else:
            result.update(vehicle.execute(self, command, now))
        return None
