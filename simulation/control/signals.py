"""Bounded MQTT observations used to align the operator overlay to a video frame."""

from bisect import bisect_left
from collections import OrderedDict
from operator import itemgetter
import math

from fleetsentinel_ingest.live.contract import LIVE_CHANNELS
from fleetsentinel_ingest.telemetry_codec import protobuf_row

_WINDOW_US = 8_000_000
_MAX_SAMPLES = 1024
_stamp = itemgetter("sensor_us")


def measurements(row):
    channel, nums = row["channel"], row["values_num"]
    if channel == "fleet_status":
        return [
            ("speed", nums.get("speed_mps"), "m/s"),
            ("steering", nums.get("steering_rad"), "rad"),
            ("brake", nums.get("brake_command"), "command"),
        ]
    if channel == "vehicle_monitor":
        return [
            ("speed", nums.get("vehicle_speed"), "km/h"),
            ("steering", nums.get("steering"), "°"),
            ("brake", nums.get("brake"), "bar"),
        ]
    if channel == "steeranglefeedback":
        return [("steering", nums.get("value"), "rad")]
    if channel == "ego_pose":
        return [("speed", nums.get("speed_mps"), "m/s")]
    velocity = row["values_vec"].get("vel")
    return [("speed", math.hypot(*velocity), "m/s")] if velocity else []


class LiveSignals:
    def __init__(self, limit=1000):
        self.limit = limit
        self.vehicles = OrderedDict()

    def observe(self, batch):
        changes = {}
        if batch.stream not in ("status", "event"):
            return changes
        for record in batch.records:
            if record.kind != "signal":
                continue
            row = protobuf_row(record.kind, record.payload)
            if row["channel"] not in LIVE_CHANNELS or row["sensor_time"] <= 0:
                continue
            for name, value, unit in measurements(row):
                if value is None or not math.isfinite(value):
                    continue
                sample = dict(sensor_us=row["sensor_time"], value=value, unit=unit)
                if self._remember(batch.vehicle_id, name, sample):
                    changes.setdefault(name, []).append(sample)
        return changes

    def _remember(self, vehicle, name, sample):
        series = self.vehicles.setdefault(vehicle, {}).setdefault(name, [])
        self.vehicles.move_to_end(vehicle)
        if len(self.vehicles) > self.limit:
            self.vehicles.popitem(last=False)
        stamp = sample["sensor_us"]
        index = bisect_left(series, stamp, key=_stamp)
        if series and (
            stamp < _stamp(series[-1]) - _WINDOW_US
            or (index < len(series) and _stamp(series[index]) == stamp)
        ):
            return False
        if index == 0 and len(series) >= _MAX_SAMPLES:
            return False
        series.insert(index, sample)
        expired = bisect_left(series, _stamp(series[-1]) - _WINDOW_US, key=_stamp)
        del series[: max(expired, len(series) - _MAX_SAMPLES)]
        return True

    def snapshot(self, vehicle):
        return {name: list(series) for name, series in self.vehicles.get(vehicle, {}).items()}
