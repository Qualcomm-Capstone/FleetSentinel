"""Individual, timestamp-ordered nuScenes events; no scene MCAP prerequisite."""
from dataclasses import dataclass
from heapq import merge
from pathlib import Path

from .mcap_writer import _raw_topic
from .nuscenes_source import _iter_sample_data, _iter_samples, iter_native_signals
from .signal_encoding import signal_row


@dataclass(frozen=True)
class SensorEvent:
    sensor_time: int
    kind: str
    channel: str
    row: dict | None = None
    filename: str | None = None
    encoding: str = "json"

    def raw_bytes(self, dataroot):
        # Called only when this event is due, never by the merge/lookahead.
        root = Path(dataroot).resolve()
        path = (root / self.filename).resolve()
        if not path.is_relative_to(root):
            raise ValueError("sensor file escapes dataset root")
        return path.read_bytes()


def scene_calibration(nusc, scene):
    first = nusc.get("sample", scene["first_sample_token"])
    result = {}
    for name, token in first["data"].items():
        sd = nusc.get("sample_data", token)
        cs = nusc.get("calibrated_sensor", sd["calibrated_sensor_token"])
        result[name] = dict(channel=name, translation=cs["translation"], rotation=cs["rotation"],
                            camera_intrinsic=cs["camera_intrinsic"], width=sd.get("width"),
                            height=sd.get("height"), fileformat=sd.get("fileformat"))
    return result


def iter_scene_events(nusc, scene, vehicle_id, can_api=None):
    def signals():
        for row in iter_native_signals(nusc, scene, vehicle_id, can_api):
            yield SensorEvent(row.sensor_time, "signal", row.channel, row=signal_row(row))

    def raw(channel):
        for sd in _iter_sample_data(nusc, scene, channel):
            topic, encoding = _raw_topic(channel, Path(sd["filename"]).suffix)
            yield SensorEvent(sd["timestamp"], "raw", topic, filename=sd["filename"], encoding=encoding)

    def perception():
        for sample in _iter_samples(nusc, scene):
            for token in sample["anns"]:
                ann = nusc.get("sample_annotation", token)
                attrs = ann["attribute_tokens"]
                row = dict(scene_id=scene["token"], sample_id=sample["token"],
                           sensor_time=sample["timestamp"], track_id=ann["instance_token"],
                           category=ann["category_name"],
                           attribute=nusc.get("attribute", attrs[0])["name"] if attrs else None,
                           visibility=nusc.get("visibility", ann["visibility_token"])["level"],
                           num_lidar_pts=ann["num_lidar_pts"], num_radar_pts=ann["num_radar_pts"])
                row.update(zip(("center_x", "center_y", "center_z"), ann["translation"]))
                row.update(zip(("size_w", "size_l", "size_h"), ann["size"]))
                row.update(zip(("rot_w", "rot_x", "rot_y", "rot_z"), ann["rotation"]))
                yield SensorEvent(sample["timestamp"], "perception", "perception", row=row)

    channels = nusc.get("sample", scene["first_sample_token"])["data"]
    yield from merge(signals(), perception(), *(raw(c) for c in sorted(channels)),
                     key=lambda event: event.sensor_time)
