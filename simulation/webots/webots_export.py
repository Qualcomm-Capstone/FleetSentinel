"""Export measured Webots camera/LiDAR data to the nuScenes devkit table layout.

This is a synthetic, partial-modality dataset, not a nuScenes sensor emulator.
Unknown intensity is IEEE NaN. Radar, IMU and incomplete annotation records stay
in byte-identical source MCAPs; they are never padded into nuScenes records.
"""
from __future__ import annotations

from bisect import bisect_left
from collections import Counter, defaultdict
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import tempfile
import uuid

from mcap.records import Channel, Message, Metadata
from mcap.stream_reader import StreamReader
import numpy as np
from PIL import Image

from simulation.webots.webots_source import LIDAR_DTYPE, LIDAR_ENCODING

TABLES = ("category", "attribute", "visibility", "instance", "sensor", "calibrated_sensor",
          "ego_pose", "log", "scene", "sample", "sample_data", "sample_annotation", "map")
VERSION = "v1.0-webots"


def _json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def _messages(paths):
    for path in paths:
        with path.open("rb") as stream:
            channels = {}
            for record in StreamReader(stream).records:
                if isinstance(record, Channel):
                    channels[record.id] = record
                elif isinstance(record, Metadata):
                    yield None, None, record
                elif isinstance(record, Message):
                    yield channels[record.channel_id], record.log_time // 1000, record.data


def _finite_vector(value, count):
    array = np.asarray(value, dtype=float)
    if array.shape != (count,) or not np.isfinite(array).all():
        raise ValueError("invalid recorded transform")
    return array


def lidar_to_nuscenes(payload):
    """Keep only actual returns. Preserve xyz and layer; mark intensity missing."""
    if not payload or len(payload) % LIDAR_DTYPE.itemsize:
        raise ValueError("empty or truncated Webots LiDAR")
    cloud = np.frombuffer(payload, dtype=LIDAR_DTYPE)
    xyz = np.column_stack([cloud[k] for k in ("x", "y", "z")])
    valid = np.isfinite(xyz).all(axis=1)
    if not valid.any():
        raise ValueError("LiDAR frame has no finite returns")
    if (cloud["layer_id"] < 0).any():
        raise ValueError("negative LiDAR layer")
    output = np.full((int(valid.sum()), 5), np.nan, dtype="<f4")
    output[:, :3] = xyz[valid]
    output[:, 4] = cloud["layer_id"][valid]
    return output.tobytes(), int((~valid).sum())


def export_webots(state_dir, destination, *, version=VERSION):
    """Export one completed run, atomically, without overwriting another dataset."""
    state, destination = Path(state_dir).resolve(), Path(destination).absolute()
    if not re.fullmatch(r"v[0-9][A-Za-z0-9._-]*", version):
        raise ValueError("version must be a simple v-prefixed directory name")
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(f"destination already exists: {destination}")
    if destination.resolve().is_relative_to(state):
        raise ValueError("export destination must be outside the capture directory")
    result = json.loads((state / "result.json").read_text())
    if result.get("source") != "webots" or result.get("complete") is not True:
        raise ValueError("export requires a completed Webots result.json")
    paths = [Path(p).resolve() for p in result["raw_files"]]
    if not paths or len(set(paths)) != len(paths):
        raise ValueError("missing or duplicate run MCAPs")
    if any(p.suffix != ".mcap" or not p.is_relative_to(state) for p in paths):
        raise ValueError("run MCAPs must be inside the capture directory")
    destination.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".webots-export-", dir=destination.parent))
    try:
        # Snapshot first: all scans and the exported provenance refer to these
        # same immutable bytes, even if a later capture reuses the source spool.
        originals = stage / "webots-source"
        originals.mkdir()
        sources = []
        for i, path in enumerate(paths):
            target = originals / f"{i:03d}-{path.name}"
            shutil.copyfile(path, target)
            with target.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            sources.append(dict(filename=str(target.relative_to(stage)), sha256=digest,
                                size_bytes=target.stat().st_size))
        _json(originals / "result.json", result)
        report = _build([stage / s["filename"] for s in sources], stage, result, version)
        report["source_files"] = sources
        _json(stage / "export-manifest.json", report)
        # Check the real installed devkit and existing FleetSentinel reader before
        # publishing a directory that looks complete.
        report["validation"] = validate_export(stage, version)
        _json(stage / "export-manifest.json", report)
        if destination.exists():
            raise FileExistsError(destination)
        stage.rename(destination)
        return report
    except BaseException:
        shutil.rmtree(stage)
        raise


def _build(paths, root, result, version):
    frames, poses, gps, calibs = defaultdict(list), {}, {}, {}
    map_record = None
    topics = Counter()
    scene_id = result["scene_id"]
    for channel, stamp, data in _messages(paths):
        if channel is None:
            if data.name == "fleetsentinel.raw":
                if data.metadata.get("scene_id") != scene_id:
                    raise ValueError("MCAPs from multiple scenes cannot be combined")
                incoming = json.loads(data.metadata["calibration"])
                if calibs and incoming != calibs:
                    raise ValueError("sensor calibration changed within the run")
                calibs = incoming
            continue
        topics[channel.topic] += 1
        if channel.topic == "/simulation/map":
            if map_record is not None:
                raise ValueError("duplicate world geometry")
            map_record = json.loads(data)
        elif channel.topic == "/simulation/ego_pose":
            if stamp in poses:
                raise ValueError("duplicate physics pose")
            pose = json.loads(data)
            if pose.get("source") != "simulation_ground_truth":
                raise ValueError("pose provenance missing")
            _finite_vector(pose["translation"], 3)
            q = _finite_vector(pose["rotation"], 4)
            if not np.isclose(np.linalg.norm(q), 1):
                raise ValueError("pose quaternion is not normalized")
            poses[stamp] = pose
        elif channel.topic == "/vehicle/signal":
            gps[stamp] = json.loads(data)
        elif channel.topic.startswith(("/camera/", "/lidar/")):
            name = channel.topic.rsplit("/", 1)[-1]
            if not re.fullmatch(r"(?:CAM|LIDAR)_[A-Z_]+", name):
                raise ValueError("unsafe sensor channel")
            if name not in calibs or calibs[name].get("source") != "webots":
                raise ValueError("missing Webots calibration")
            frames[name].append((stamp, channel.message_encoding))
    if not map_record or not poses:
        raise ValueError("exact physics poses/world geometry missing; rerun webots_ingest.py with the updated recorder")
    if map_record.get("source") != "simulation_ground_truth":
        raise ValueError("world geometry provenance missing")
    if "LIDAR_TOP" not in frames or not any(c.startswith("CAM_") for c in frames):
        raise ValueError("camera and LIDAR_TOP required")
    expected = result["sensor_counts"]
    for name, count in expected.items():
        kind = result["sensor_specs"][name]["kind"]
        if topics[f"/{kind}/{name}"] != count:
            raise ValueError(f"incomplete recording for {name}")
    for name, items in frames.items():
        items.sort()
        if len({t for t, _ in items}) != len(items):
            raise ValueError(f"duplicate sensor timestamp: {name}")
        if any(t not in poses for t, _ in items):
            raise ValueError(f"exact sensor-time ego pose missing: {name}; no interpolation is performed")
    if any(t not in gps for t, _ in frames["LIDAR_TOP"]):
        raise ValueError("LiDAR-time GPS missing; cannot preserve the existing signal reader")

    tables = {name: [] for name in TABLES}
    def token(*parts):
        return uuid.uuid5(uuid.NAMESPACE_URL, json.dumps([scene_id, *parts])).hex
    scene_token, log_token, map_token = token("scene"), token("log"), token("map")
    # nuScenes raster maps use a south-west origin. Shift world poses by the
    # observed ground rectangle's south-west corner; never relabel Seoul as Boston.
    ground = map_record["surfaces"]["FLEET_GROUND"]
    road = map_record["surfaces"]["FLEET_ROAD"]
    center, size = _finite_vector(ground["center"], 3), _finite_vector(ground["size"], 3)
    road_center, road_size = _finite_vector(road["center"], 3), _finite_vector(road["size"], 3)
    if (size <= 0).any() or (road_size <= 0).any() or max(size[:2]) > 1000:
        raise ValueError("invalid or oversized recorded map")
    shift = np.array([*(size[:2] / 2 - center[:2]), 0.])
    resolution = .1
    width, height = np.ceil(size[:2] / resolution).astype(int)
    x = np.arange(width) * resolution - shift[0]
    y = (height - np.arange(height)) * resolution - shift[1]
    mask = ((np.abs(y[:, None] - road_center[1]) <= road_size[1] / 2) &
            (np.abs(x[None, :] - road_center[0]) <= road_size[0] / 2)).astype("uint8") * 255
    (root / "maps").mkdir()
    Image.fromarray(mask).save(root / "maps/webots-road.png")
    tables["map"].append(dict(token=map_token, filename="maps/webots-road.png", log_tokens=[log_token],
                              category="semantic_prior", source="simulation_ground_truth", semantic="road_surface_only"))
    tables["log"].append(dict(token=log_token, logfile=scene_id, vehicle="webots-tesla",
                              date_captured="", location="webots:fleet_sensors", source="webots"))
    # Include boundary keyframes so the existing first/last-keyframe chain reader
    # sees EVERY raw frame, including the opening partial 0.5 s interval.
    epoch = map_record["timeline_origin_us"]
    first = min(items[0][0] for items in frames.values())
    last = max(items[-1][0] for items in frames.values())
    anchors = sorted({first, last, *range(epoch + 500_000, last + 1, 500_000)})
    anchors = [t for t in anchors if first <= t <= last]
    if len(anchors) < 2:
        raise ValueError("recording too short for a scene")
    for i, stamp in enumerate(anchors):
        tables["sample"].append(dict(token=token("sample", stamp), timestamp=stamp, scene_token=scene_token,
            prev=token("sample", anchors[i-1]) if i else "",
            next=token("sample", anchors[i+1]) if i+1 < len(anchors) else ""))
    tables["scene"].append(dict(token=scene_token, log_token=log_token, name=scene_id,
        description="Webots synthetic camera/LiDAR subset; see export-manifest.json for missing modalities.",
        nbr_samples=len(anchors), first_sample_token=tables["sample"][0]["token"],
        last_sample_token=tables["sample"][-1]["token"]))
    pose_times = sorted({t for items in frames.values() for t, _ in items})
    for stamp in pose_times:
        pose = poses[stamp]
        row = dict(token=token("pose", stamp), timestamp=stamp,
                   translation=(_finite_vector(pose["translation"], 3) + shift).tolist(),
                   rotation=pose["rotation"], source="webots", pose_origin="simulation_ground_truth")
        if stamp in gps:
            row.update(lat=gps[stamp]["lat"], lon=gps[stamp]["lon"])
        tables["ego_pose"].append(row)
    destinations = {}
    for name, items in sorted(frames.items()):
        camera = name.startswith("CAM_")
        calib = calibs[name]
        _finite_vector(calib["translation"], 3)
        _finite_vector(calib["rotation"], 4)
        tables["sensor"].append(dict(token=token("sensor", name), channel=name, modality="camera" if camera else "lidar"))
        tables["calibrated_sensor"].append(dict(token=token("calib", name), sensor_token=token("sensor", name),
            translation=calib["translation"], rotation=calib["rotation"], camera_intrinsic=calib.get("camera_intrinsic", [])))
        stamps = [t for t, _ in items]
        indices = [min(range(len(stamps)), key=lambda i: abs(stamps[i] - t)) for t in anchors]
        indices[0], indices[-1] = 0, len(stamps)-1
        if len(set(indices)) != len(indices):
            raise ValueError(f"not enough distinct frames for keyframes: {name}")
        keys = dict(zip(indices, anchors))
        for i, (stamp, encoding) in enumerate(items):
            ext = {"image/jpeg": "jpg", "image/png": "png", "application/x-fleetsentinel-bgra-lz4": "png"}.get(encoding) if camera else "bin"
            if ext is None or (not camera and encoding != LIDAR_ENCODING):
                raise ValueError(f"unsupported encoding for {name}: {encoding}")
            is_key = i in keys
            sample_stamp = keys[i] if is_key else anchors[min(bisect_left(anchors, stamp), len(anchors)-1)]
            filename = f"{'samples' if is_key else 'sweeps'}/{name}/{stamp}.{ext}"
            destinations[name, stamp] = root / filename
            tables["sample_data"].append(dict(token=token("data", name, stamp), sample_token=token("sample", sample_stamp),
                ego_pose_token=token("pose", stamp), calibrated_sensor_token=token("calib", name), timestamp=stamp,
                fileformat=ext, is_key_frame=is_key, height=calib["height"] if camera else 0,
                width=calib["width"] if camera else 0, filename=filename,
                prev=token("data", name, stamps[i-1]) if i else "",
                next=token("data", name, stamps[i+1]) if i+1 < len(items) else ""))
    removed, written = 0, 0
    for channel, stamp, data in _messages(paths):
        if channel is None or not channel.topic.startswith(("/camera/", "/lidar/")):
            continue
        name = channel.topic.rsplit("/", 1)[-1]
        if channel.topic.startswith("/lidar/"):
            data, count = lidar_to_nuscenes(data)
            removed += count
        else:
            if channel.message_encoding == "application/x-fleetsentinel-bgra-lz4":
                from fleetsentinel_ingest.clips.camera import unpack
                image = unpack(data).image()
                output = io.BytesIO()
                image.save(output, format="PNG")
                data = output.getvalue()
            with Image.open(io.BytesIO(data)) as image:
                if image.size != (calibs[name]["width"], calibs[name]["height"]):
                    raise ValueError("image dimensions disagree with calibration")
                image.verify()
        path = destinations[name, stamp]
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(data)
        written += 1
    table_dir = root / version
    table_dir.mkdir()
    for name, rows in tables.items():
        _json(table_dir / f"{name}.json", rows)
    return dict(format="nuscenes-devkit", version=version, source="webots", scene_id=scene_id,
        scope="camera_lidar_subset", counts={name: len(items) for name, items in sorted(frames.items())},
        sample_count=len(anchors), sample_data_count=written, source_topic_counts=dict(topics),
        world_to_dataset_translation=shift.tolist(), pose_policy="exact physics pose at sensor timestamp; no interpolation",
        keyframe_policy="2 Hz plus opening/closing boundary frames; all raw frames retained",
        missing_values={"lidar_intensity": "IEEE NaN (missing), not zero or estimated intensity",
                        "radar": "not exported as PCD: elevation, Cartesian velocity, RCS and quality flags unavailable",
                        "annotations": "standard table empty: visibility and sensor point counts unavailable",
                        "CAN": "not generated; native signals preserved in source MCAPs"},
        lidar_nonreturns_excluded=removed,
        original_preservation="all original MCAP bytes retained, including radar, signals, boxes, LiDAR point times/nonreturns",
        map_policy="recorded simulated road surface raster, 0.1 m/pixel; no real-world map or HD map expansion")


def validate_export(root, version=VERSION):
    """Exercise the unmodified devkit and the existing ingestion API."""
    from nuscenes.nuscenes import NuScenes
    from nuscenes.utils.data_classes import LidarPointCloud
    from simulation.nuscenes.nuscenes_source import extract_native_signals, extract_scene
    root = Path(root)
    nusc = NuScenes(version=version, dataroot=str(root), verbose=False)
    scene = nusc.scene[0]
    extract = extract_scene(nusc, scene, "validation-vehicle")
    native = extract_native_signals(nusc, scene, "validation-vehicle")
    if len(extract.raw) != len(nusc.sample_data):
        raise ValueError("existing reader dropped raw frames at scene boundaries")
    lidar = [sd for sd in nusc.sample_data if sd["channel"] == "LIDAR_TOP"]
    if len(extract.signals) != len(lidar) or len(native) != len(lidar):
        raise ValueError("existing reader dropped signal poses")
    for sd in nusc.sample_data:
        path, boxes, intrinsic = nusc.get_sample_data(sd["token"])
        if not Path(path).is_file():
            raise ValueError("sample_data file missing")
        if sd["sensor_modality"] == "lidar":
            cloud = LidarPointCloud.from_file(path).points
            if not np.isfinite(cloud[:3]).all() or not np.isnan(cloud[3]).all():
                raise ValueError("invalid LiDAR missing-value contract")
    return dict(devkit_load=True, sample_data_read=len(nusc.sample_data),
                existing_extract_scene_raw=len(extract.raw), existing_native_signals=len(native),
                lidar_frames_read=len(lidar), missing_intensity_verified=True)
