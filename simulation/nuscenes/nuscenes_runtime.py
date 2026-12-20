"""Paced source -> individual durable admission; independent sender ticks.

Signals/perception and their replay cursor commit together. Raw bytes are fsynced
before cursor advancement; a crash between those commits can replay one raw frame
(at-least-once), but cannot skip an accepted frame. Source data is read-only.
"""
from collections import deque
import json

from fleetsentinel_ingest.incident_signals import SAMPLE_INTERVAL_US, append_signal, selected_signal
from fleetsentinel_ingest.telemetry_store import CapacityError


class SceneReplay:
    def __init__(self, events, collector, recorder, *, source_id, dataroot, epoch_us, monotonic_us,
                 live_edge=None, read_raw=None):
        self.events = iter(events)
        self.lookahead = deque()
        self.collector, self.recorder, self.store = collector, recorder, collector.store
        self.source_id, self.dataroot = source_id, dataroot
        self.read_raw = read_raw if read_raw is not None else lambda event: event.raw_bytes(self.dataroot)
        self.live_edge = live_edge
        saved = self.store.get_meta("scene_replay")
        self.state = json.loads(saved) if saved else dict(source_id=source_id, cursor=-1,
                                                         epoch_us=epoch_us, complete=False)
        if self.state["source_id"] != source_id:
            raise ValueError("state directory belongs to a different scene; use a new directory")
        if saved is None:
            with self.store.atomic():
                self._save()
        self.index = -1
        self.current = None
        self.source_start = None
        self.resume_source = None
        self.start_us = monotonic_us
        self.counts = {"signal": 0, "perception": 0, "raw": 0}
        self.blocked = False
        self.max_lag_us = 0
        self.last_incident_sample = {}
        self.state.setdefault("time_segments", [{"from_index": 0, "epoch_us": self.state["epoch_us"]}])
        if not self.state["complete"]:
            self._advance()
            if saved and self.current is not None:
                # Resume at wall time now, preserving timestamps already committed.
                # Keep the piecewise source->replay mapping for audit/export. Downtime
                # is an explicit gap, never silently presented as continuous capture.
                resumed_epoch = max(self.state["epoch_us"], epoch_us - self.resume_source + self.source_start)
                if resumed_epoch != self.state["epoch_us"]:
                    self.state["epoch_us"] = resumed_epoch
                    self.state["time_segments"].append({"from_index": self.index, "epoch_us": resumed_epoch})
                    with self.store.atomic():
                        self._save()

    @property
    def done(self):
        return self.state["complete"]

    def _save(self):
        self.store.set_meta("scene_replay", json.dumps(self.state, sort_keys=True))

    def has_due_input(self, monotonic_us):
        return (self.current is not None and not self.blocked
                and self.start_us + self.current.sensor_time - self.resume_source <= monotonic_us)

    def _advance(self):
        self._raw_written = False
        while True:
            event = self.lookahead.popleft() if self.lookahead else next(self.events, None)
            if event is None:
                break
            self.index += 1
            if self.source_start is None:
                self.source_start = event.sensor_time
            if self.index <= self.state["cursor"]:
                continue
            self.current = event
            if self.resume_source is None:
                self.resume_source = event.sensor_time
            return
        self.current = None
        # Close the physical tail at EOF; no scene-sized staging buffer exists.
        self.recorder.close()
        if self.live_edge is not None:
            self.live_edge.end_source()
        with self.store.atomic():
            self.state["complete"] = True
            self._save()

    def _journal_only(self, event):
        if event.kind == "perception":
            return True
        if event.kind != "signal" or event.channel == "pose":
            return False  # Raw writes and braking transitions have separate commit boundaries.
        timestamp = self.state["epoch_us"] + event.sensor_time - self.source_start
        return (timestamp - self.last_incident_sample.get(event.channel, -SAMPLE_INTERVAL_US) < SAMPLE_INTERVAL_US
                or selected_signal(event.row) is None)

    def _commit_due_batch(self, now_ms, monotonic_us, limit):
        """Commit consecutive due SQLite-only observations with their last cursor."""
        if limit < 2 or self.collector.policy.delivery_mode != "batch" or not self._journal_only(self.current):
            return 0
        group = [self.current]
        while len(group) < min(limit, self.collector.MAX_OBSERVATION_BATCH):
            offset = len(group) - 1
            if offset == len(self.lookahead):
                following = next(self.events, None)
                if following is None:
                    break
                self.lookahead.append(following)
            event = self.lookahead[offset]
            if self.start_us + event.sensor_time - self.resume_source > monotonic_us or not self._journal_only(event):
                break
            group.append(event)
        if len(group) == 1:
            return 0
        observations = []
        for event in group:
            row = event.row | {"sensor_time": self.state["epoch_us"] + event.sensor_time - self.source_start}
            if event.kind == "signal":
                row["log_time"] = now_ms * 1000
            observations.append((event.kind, row))
        updated = self.state | {"cursor": self.index + len(group) - 1}
        try:
            with self.store.atomic():
                self.collector.journal_observations(observations, now_ms)
                self.store.set_meta("scene_replay", json.dumps(updated, sort_keys=True))
        except CapacityError:
            return 0  # Retry just the head. A prefix may still fit the storage budget.
        self.state = updated
        for event in group:
            self.counts[event.kind] += 1
        for _ in group[1:]:
            self.lookahead.popleft()
        self.index += len(group) - 1
        self._advance()
        return len(group)

    def tick(self, now_ms, monotonic_us, limit=32):
        admitted = 0
        while self.current is not None and admitted < limit:
            event = self.current
            due = self.start_us + event.sensor_time - self.resume_source
            if monotonic_us < due:
                break
            self.max_lag_us = max(self.max_lag_us, monotonic_us - due)
            committed = self._commit_due_batch(now_ms, monotonic_us, limit - admitted)
            if committed:
                admitted += committed
                self.blocked = False
                continue
            timestamp = self.state["epoch_us"] + event.sensor_time - self.source_start
            preview = None
            row = event.row | {"sensor_time": timestamp} if event.row is not None else None
            incident_signal = None
            braking = self.state.get("braking", False)
            anomaly = False
            if event.kind == "signal":
                row["log_time"] = now_ms * 1000
                if event.channel == "pose" and (acceleration := row["values_vec"].get("accel")):
                    previously_braking = braking
                    braking = acceleration[0] < -2.0 if braking else acceleration[0] <= -3.0
                    anomaly = braking and not previously_braking
                if anomaly or timestamp - self.last_incident_sample.get(event.channel, -SAMPLE_INTERVAL_US) >= SAMPLE_INTERVAL_US:
                    incident_signal = selected_signal(row)
            try:
                if event.kind == "raw" or incident_signal is not None:
                    # The recorder fsyncs before the SQLite cursor advances.
                    # Retry coverage without appending the same record in-process.
                    if self._raw_written:
                        self.recorder.refresh_coverage()
                    else:
                        before = self.recorder.durable_messages
                        try:
                            if incident_signal is not None:
                                append_signal(self.recorder, incident_signal)
                            else:
                                payload = self.read_raw(event)
                                self.recorder.append(timestamp, event.channel, payload,
                                                     message_encoding=event.encoding)
                                if self.live_edge is not None and event.channel.startswith("/camera/"):
                                    preview = payload
                        finally:
                            self._raw_written = self.recorder.durable_messages > before
                with self.store.atomic():
                    if event.kind == "signal":
                        self.collector.observe(row, now_ms=now_ms, anomaly=anomaly)
                    elif event.kind == "perception":
                        self.collector.observe_perception(row, now_ms=now_ms)
                    updated = self.state | {"cursor": self.index, "braking": braking}
                    self.store.set_meta("scene_replay", json.dumps(updated, sort_keys=True))
                self.state = updated
            except CapacityError:
                self.blocked = True
                break
            self.blocked = False
            if incident_signal is not None:
                self.last_incident_sample[event.channel] = timestamp
            if preview is not None:
                # Only a latest-frame mailbox write; encoding/networking never
                # executes on the durable acquisition thread.
                self.live_edge.offer(event.channel.rsplit("/", 1)[-1], timestamp, preview)
            self.counts[event.kind] += 1
            admitted += 1
            self._advance()
        return admitted
