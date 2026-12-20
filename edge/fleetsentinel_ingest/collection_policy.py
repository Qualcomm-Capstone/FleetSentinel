"""Collection decisions use receive time; sensor timestamps remain unchanged in telemetry."""
from __future__ import annotations

import json
import math
import time
from dataclasses import asdict, dataclass, field, replace

from .mqtt_contract import canonical, identity
from .telemetry_codec import encode_perception, encode_signal


def validate_clip_command(command):
    if command["type"] == "clip_status":
        identity(command["request_id"])
        return
    start, end = command["start_us"], command["end_us"]
    if (type(start) is not int or type(end) is not int
            or not 0 <= start < end or end - start > 60_000_000):
        raise ValueError("clip window must be positive and at most 60 seconds")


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
        if any(type(v) is not int for v in (self.version, self.normal_ms, self.min_ms, self.focus_ms,
                                           self.focus_until_ms, self.history_ms, self.anomaly_focus_ms)):
            raise ValueError("policy times/version must be integers")
        if self.version < 0 or self.focus_until_ms < 0:
            raise ValueError("negative policy version/focus time")
        if (not 100 <= self.normal_ms <= 60000 or not 0 <= self.focus_ms <= self.normal_ms
                or not 100 <= self.min_ms <= self.normal_ms):
            raise ValueError("invalid reporting interval")
        if not 0 <= self.history_ms <= 3600000 or not 0 < self.anomaly_focus_ms <= 300000:
            raise ValueError("history/focus exceeds policy bounds")
        if (not isinstance(self.channels, (list, tuple))
                or not isinstance(self.focus_channels, (list, tuple))
                or not self.channels or len(self.channels) + len(self.focus_channels) > 32 or any(
                    not isinstance(c, str) or not c.strip() for c in (*self.channels, *self.focus_channels))):
            raise ValueError("invalid selected channels")
        for mapping in (self.channel_intervals_ms, self.thresholds):
            if not isinstance(mapping, dict) or any(not isinstance(k, str) or not k.strip() for k in mapping):
                raise ValueError("policy channel intervals/thresholds must be objects with signal names")
        if any(type(v) is not int or not 100 <= v <= 60000 for v in self.channel_intervals_ms.values()):
            raise ValueError("invalid per-channel reporting interval")
        try:
            invalid = any(type(v) not in (int, float) or not math.isfinite(v) or v < 0
                          for v in self.thresholds.values())
        except OverflowError:
            invalid = True
        if invalid:
            raise ValueError("invalid change threshold")

    @classmethod
    def from_command(cls, command):
        """The dispatcher and the vehicle enforce the same policy shape/lifetime."""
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
        focused = (not self.focus_channels or "*" in self.focus_channels
                   or channel is None or channel in self.focus_channels)
        return min(normal, self.focus_ms) if now_ms < self.focus_until_ms and focused else normal

    def selected(self, channel, now_ms):
        return ("*" in self.channels or channel in self.channels
                or (now_ms < self.focus_until_ms
                    and ("*" in self.focus_channels or channel in self.focus_channels)))


class Collector:
    MAX_OBSERVATION_BATCH = 32

    def __init__(self, store, policy=None, clock=None, *, raw_store=None, clip_uploader=None, live_edge=None):
        self.store = store
        self.raw_store, self.clip_uploader = raw_store, clip_uploader
        self.live_edge = live_edge
        self.raw_exports = None
        if raw_store is not None:
            with store.atomic():
                store.db.execute("CREATE TABLE IF NOT EXISTS raw_anomaly_episodes "
                                 "(event_us INTEGER PRIMARY KEY, request_id TEXT NOT NULL)")
        self.clock = clock or (lambda: int(time.time() * 1000))
        saved = store.get_meta("policy")
        self._policy = Policy(**json.loads(saved)) if saved else (policy or Policy())
        if saved is None:
            with store.atomic():
                store.set_meta("policy", json.dumps(asdict(self._policy)))
        self.anomaly_until_ms = int(store.get_meta("anomaly_until_ms") or 0)
        self.last = {}

    @property
    def policy(self):
        # Operator policy and incident state have independent lifetimes. Old DBs
        # without incident metadata retain their saved policy until it expires.
        if self.anomaly_until_ms > self._policy.focus_until_ms:
            return replace(self._policy, focus_until_ms=self.anomaly_until_ms)
        return self._policy

    def observe(self, row, *, now_ms=None, anomaly=False):
        now = self.clock() if now_ms is None else now_ms
        event_us = row.get("sensor_time")
        if anomaly and (type(event_us) is not int or event_us < 0):
            raise ValueError("anomaly sensor_time must be nonnegative integer microseconds")
        payload = encode_signal(row)
        if not anomaly and self.policy.delivery_mode == "batch":
            self.store.record_local(payload, now, delivery=(row["channel"], "signal"), sensor_time_us=event_us)
            return None
        with self.store.atomic():
            self.store.record_local(payload, now, sensor_time_us=event_us)
            policy = self.policy
            anomaly_until = self.anomaly_until_ms
            if anomaly:
                anomaly_until = max(anomaly_until, now + policy.anomaly_focus_ms)
                policy = replace(policy, focus_until_ms=max(policy.focus_until_ms, anomaly_until))
                self.store.enqueue("event", "signal", payload, now, max(100, policy.focus_ms))
                # Promotion occurs once per anomaly episode, not once per anomalous sample.
                if self.anomaly_until_ms <= now:
                    self.store.defer_history(now - policy.history_ms, now)
                if self.raw_store is not None:
                    # Raw incidents use event time independently of receive-time
                    # focus. Buffered incidents can arrive seconds apart, and a
                    # replayed older incident must still find its original pin.
                    # Reuse only the existing clip's forward post-event window;
                    # an earlier event needs its own pre-event history selection.
                    episode = self.store.db.execute(
                        "SELECT request_id FROM raw_anomaly_episodes WHERE event_us>? AND event_us<=? LIMIT 1",
                        (event_us - 20000000, event_us)).fetchone()
                    if episode is None:
                        request_id = f"anomaly-{self.store.boot_id}-{event_us}"
                        self.raw_store.anomaly(request_id, event_us, now_us=now * 1000)
                        self.store.db.execute("INSERT INTO raw_anomaly_episodes VALUES (?,?)", (event_us, request_id))
                self.store.set_meta("policy", json.dumps(asdict(self._policy)))
                self.store.set_meta("anomaly_until_ms", str(anomaly_until))
                result = "event"
            else:
                result = None
            channel = row["channel"]
            previous = self.last.get(channel)
            interval = policy.interval(now, channel)
            elapsed = now - previous[0] if previous else interval
            changed = previous and (row["values_str"] != previous[1]["values_str"] or any(
                name in row["values_num"] and abs(row["values_num"][name] - previous[1]["values_num"].get(name, 0)) >= threshold
                for name, threshold in policy.thresholds.items()))
            if policy.delivery_mode == "sampled" and not anomaly and policy.selected(channel, now) and (
                    elapsed >= interval or (previous and previous[2] != interval)
                    or (changed and elapsed >= policy.min_ms)):
                self.store.enqueue("status", "signal", payload, now, max(100, interval))
                result = "status"
        # Advance memory only after SQLite commits successfully.
        self.anomaly_until_ms = anomaly_until
        if result == "status":
            self.last[channel] = (now, row, interval)
        if anomaly:
            # The event and selected history are already durable. A full history
            # outbox must not roll back the event or its focus policy.
            self.store.drain_history()
        return result

    def observe_perception(self, row, *, now_ms=None):
        now = self.clock() if now_ms is None else now_ms
        self.store.record_local(encode_perception(row), now, kind="perception",
                                delivery=("perception", "perception"), sensor_time_us=row["sensor_time"])

    def journal_observations(self, observations, now_ms):
        """Store a bounded group of normal batch-mode inputs under one receive time."""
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
        """Commit already available normal samples together, without a wait timer.

        A successful return admits the whole batch. The owner retains every input
        on failure; reporting cursors must roll back along with SQLite rows.
        Anomalies use observe(anomaly=True) as an independent durable boundary.
        """
        if not 1 <= len(observations) <= self.MAX_OBSERVATION_BATCH:
            raise ValueError("invalid observation batch size")
        with self.store.lock:
            if self.store.db.in_transaction:
                raise RuntimeError("observation batch must own its transaction")
            previous = self.last.copy()
            try:
                with self.store.atomic():
                    for row, received_ms in observations:
                        self.observe(row, now_ms=received_ms)
            except BaseException:
                self.last = previous
                raise

    def command(self, command):
        now = self.clock()
        try:
            command_id = identity(command["command_id"])
            wire = canonical(command)
            if len(wire) > 8192 or command["vehicle_id"] != self.store.vehicle_id:
                raise ValueError("command identity/size mismatch")
        except (ValueError, KeyError, TypeError):
            return {"status": "rejected", "reason": "invalid command"}
        result = dict(command_id=command_id, vehicle_id=self.store.vehicle_id, status="applied")
        updated = None
        with self.store.atomic():
            prior = self.store.db.execute("SELECT command,result FROM receipts WHERE id=?", (command_id,)).fetchone()
            if prior:
                return json.loads(prior[1]) if prior[0] == wire else result | {"status": "rejected", "reason": "id reused"}
            try:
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
                elif command["type"] == "live_sync":
                    from .live_sessions import validate_live_command
                    if self.live_edge is None:
                        raise ValueError("live media is disabled")
                    validate_live_command(command)
                    previous = json.loads(self.store.get_meta("live_desired") or "{}")
                    if command["version"] <= previous.get("version", 0):
                        raise ValueError("stale live version")
                    self.store.set_meta("live_desired", json.dumps(command, sort_keys=True))
                    result["live"] = self.live_edge.status()
                elif command["type"] in ("raw_export_request", "raw_export_status", "raw_export_retry"):
                    if self.raw_exports is None:
                        raise ValueError("raw export is disabled")
                    if command["type"] == "raw_export_request":
                        result["export"] = self.raw_exports.request(command, context={
                            "snapshot_time_us": now * 1000,
                            "snapshot_scope": "request_time",
                            "collection_policy": asdict(self.policy),
                            "replay": json.loads(self.store.get_meta("scene_replay") or "{}"),
                            "raw_diagnostics": self.raw_store.diagnostics(),
                            "incident_episodes": [dict(event_us=row[0], request_id=row[1]) for row in
                                self.store.db.execute("SELECT event_us,request_id FROM raw_anomaly_episodes WHERE event_us>=? AND event_us<? ORDER BY event_us",
                                    (command["start_us"], command["end_us"]))],
                            "model_version": None,
                            "unavailable": ["onboard_model_output", "model_version", "actuator_decisions", "diagnostics_at_capture_time"],
                        })
                    else:
                        identity(command["request_id"])
                        action = self.raw_exports.retry if command["type"] == "raw_export_retry" else self.raw_exports.status
                        result["export"] = action(command["request_id"])
                        if result["export"] is None:
                            raise ValueError("unknown export request")
                elif command["type"] == "history_request":
                    start, end = command["start_ms"], command["end_ms"]
                    if type(start) is not int or type(end) is not int or not now - self.store.retention_ms <= start <= end <= now:
                        raise ValueError("history window outside retention")
                    # Applied means the retained selection is durable, not that
                    # the upload has completed. Movement uses the bounded retry path.
                    result["records"] = self.store.defer_history(start, end)
                elif command["type"] in ("clip_request", "clip_status"):
                    if self.raw_store is None:
                        raise ValueError("raw clip collection is disabled")
                    validate_clip_command(command)
                    if command["type"] == "clip_request":
                        result["clip"] = self.raw_store.request_clip(
                            command_id, command["start_us"], command["end_us"], now_us=now * 1000)
                    else:
                        result["clip"] = self.raw_store.request_status(command["request_id"])
                        if result["clip"] is None:
                            raise ValueError("unknown raw clip request")
                    if self.clip_uploader is not None:
                        result["clip_upload_states"] = self.clip_uploader.diagnostics()
                        result["clip"]["uploads"] = {
                            file_id: self.clip_uploader.status_for_file(file_id)
                            for file_id in result["clip"].get("file_ids", [])}
                elif command["type"] == "diagnostic":
                    result.update(pending_records=self.store.pending(),
                                  storage=self.store.storage_stats(),
                                  deferred_history_records=self.store.deferred_history(),
                                  scheduled_records=self.store.scheduled(),
                                  operator_focus_until_ms=self._policy.focus_until_ms,
                                  anomaly_focus_until_ms=self.anomaly_until_ms,
                                  policy_version=self.policy.version)
                    if self.live_edge is not None:
                        result["live"] = self.live_edge.status()
                    if self.raw_store is not None:
                        result["raw"] = self.raw_store.diagnostics()
                        result["raw_replay_state"] = self.store.get_meta("raw_replay_state")
                    if self.clip_uploader is not None:
                        result["clip_upload_states"] = self.clip_uploader.diagnostics()
                else:
                    raise ValueError("unsupported command type")
            except (KeyError, TypeError, ValueError) as exc:
                result.update(status="rejected", reason=str(exc))
                updated = None
            self.store.db.execute("INSERT INTO receipts VALUES (?,?,?)", (command_id, wire, canonical(result)))
        if updated:
            self._policy = updated
            self.last.clear()  # Next available samples announce the new cadence immediately.
        return result
