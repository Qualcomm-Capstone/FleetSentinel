"""Individual, timestamp-ordered nuScenes events; no scene MCAP prerequisite."""
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import errno
from heapq import merge
import os
from pathlib import Path

from simulation.nuscenes.mcap_writer import _raw_topic
from simulation.nuscenes.nuscenes_source import _iter_sample_data, _iter_samples, iter_native_signals
from simulation.signal_encoding import signal_row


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


@contextmanager
def open_sensor_files(dataroot):
    """Reuse directory descriptors for the read-only samples/ and sweeps/ trees."""
    root = Path(dataroot).resolve()
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as files:
        directories = {}

        def open_directory(parts):
            if parts not in directories:
                if parts:
                    parent = open_directory(parts[:-1])
                    fd = os.open(parts[-1], directory_flags, dir_fd=parent)
                else:
                    fd = os.open(root, directory_flags)
                files.callback(os.close, fd)
                directories[parts] = fd
            return directories[parts]

        def read(event):
            path = Path(event.filename)
            parents = path.parts[:-1]
            if (path.is_absolute() or ".." in path.parts
                    or (parents not in directories and len(directories) + len(parents) + 1 > 64)):
                return event.raw_bytes(root)
            try:
                fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=open_directory(parents))
            except OSError as exc:
                if exc.errno not in (errno.ELOOP, errno.ENOTDIR):
                    raise
                # Preserve datasets with symlinks and verify their resolved target.
                return event.raw_bytes(root)
            with os.fdopen(fd, "rb") as stream:
                return stream.read()

        yield read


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
