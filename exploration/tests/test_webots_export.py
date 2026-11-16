"""Real devkit reads, exact missing-value semantics and exporter failure boundaries."""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys

from mcap.writer import Writer
import numpy as np
from nuscenes.nuscenes import NuScenes
from nuscenes.utils.data_classes import LidarPointCloud
from PIL import Image
import pytest

from fleetsentinel_ingest.nuscenes_source import extract_native_signals, extract_scene
from fleetsentinel_ingest.signal_encoding import signal_row
from fleetsentinel_ingest.webots_export import export_webots, lidar_to_nuscenes
from fleetsentinel_ingest.webots_rig import profile_spec, SampleClock
from fleetsentinel_ingest.webots_source import LIDAR_DTYPE, LIDAR_ENCODING

ROOT = Path(__file__).resolve().parents[2]


def capture(tmp_path, *, missing_pose=None, map_present=True, lossless=False):
    state = tmp_path / "capture"
    state.mkdir()
    specs = profile_spec("nuscenes")
    for spec in specs.values():
        if spec["kind"] == "camera":
            spec.update(width=8, height=6)
    calibs = {name: dict(channel=name, source="webots", translation=[1, 0, 1], rotation=[1, 0, 0, 0],
                        **(dict(width=8, height=6, camera_intrinsic=[[5, 0, 4], [0, 5, 3], [0, 0, 1]])
                           if spec["kind"] == "camera" else {})) for name, spec in specs.items()}
    cloud = np.array([(3, 4, 5, 7, 1.5), (-1, 2, 3, 31, 1.6), (np.inf, np.inf, np.inf, 0, 1.7)], dtype=LIDAR_DTYPE).tobytes()
    image_buffer = io.BytesIO()
    Image.new("RGB", (8, 6), "red").save(image_buffer, format="JPEG")
    image = image_buffer.getvalue()
    if lossless:
        from fleetsentinel_ingest.raw_camera import RawCameraFrame, ENCODING
        image = RawCameraFrame(bytes([0, 0, 255, 255]) * 48, 8, 6, 0).pack()
        for spec in specs.values():
            if spec["kind"] == "camera":
                spec["encoding"] = ENCODING
    epoch = 1_700_000_000_000_000
    path = state / "run.mcap"
    clocks = {name: SampleClock(spec["hz"]) for name, spec in specs.items()}
    with path.open("wb") as stream:
        writer = Writer(stream)
        writer.start()
        writer.add_metadata("fleetsentinel.raw", {"scene_id": "webots-test", "calibration": json.dumps(calibs)})
        channels = {}
        def append(t, topic, payload, encoding="json"):
            if topic not in channels:
                channels[topic] = writer.register_channel(topic=topic, message_encoding=encoding, schema_id=0)
            data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            writer.add_message(channel_id=channels[topic], log_time=t * 1000, publish_time=t * 1000, data=data)
        for tick in range(1, 101):
            stamp = epoch + tick * 10_000
            if tick == 1 and map_present:
                append(stamp, "/simulation/map", dict(source="simulation_ground_truth", timeline_origin_us=epoch,
                    surfaces={"FLEET_GROUND": dict(center=[90, 0, -.1], size=[240, 100, .2]),
                              "FLEET_ROAD": dict(center=[90, 0, .01], size=[240, 12, .02])}))
            if tick != missing_pose:
                append(stamp, "/simulation/ego_pose", dict(source="simulation_ground_truth", translation=[tick / 10, -2.5, .5], rotation=[1, 0, 0, 0]))
            if tick % 5 == 0:
                append(stamp, "/vehicle/signal", dict(lat=37.5665, lon=126.978, pos_x=tick / 10, pos_y=-2.5, pos_z=.5,
                    quat_w=1, quat_x=0, quat_y=0, quat_z=0))
            for name, clock in clocks.items():
                if tick != clock.due_tick:
                    continue
                spec = specs[name]
                data = image if spec["kind"] == "camera" else cloud if spec["kind"] == "lidar" else b'{"targets":[],"source":"webots"}'
                append(stamp, f'/{spec["kind"]}/{name}', data, spec["encoding"])
                clock.advance()
        writer.finish()
    report = dict(source="webots", complete=True, scene_id="webots-test", raw_files=[str(path)],
                  sensor_specs=specs, sensor_counts={name: spec["hz"] for name, spec in specs.items()})
    (state / "result.json").write_text(json.dumps(report))
    return state, cloud, image


def test_full_export_real_devkit_existing_reader_and_original_preservation(tmp_path):
    state, cloud, image = capture(tmp_path)
    out = tmp_path / "dataset"
    report = export_webots(state, out)
    nusc = NuScenes(version="v1.0-webots", dataroot=str(out), verbose=False)
    assert len(nusc.sensor) == 7  # No fabricated radar PCDs or fields.
    assert len(nusc.sample_data) == 92
    assert len(nusc.sample) == 3  # Opening boundary, 0.5 s, 1 s.
    assert nusc.sample_annotation == [] and nusc.instance == []
    assert set(nusc.sample[0]["data"]) == set(nusc.sample[-1]["data"]) == {s["channel"] for s in nusc.sensor}
    original = (state / "run.mcap").read_bytes()
    source = report["source_files"][0]
    assert (out / source["filename"]).read_bytes() == original
    assert source["sha256"] == hashlib.sha256(original).hexdigest()
    assert report["lidar_nonreturns_excluded"] == 20
    for sd in nusc.sample_data:
        pose = nusc.get("ego_pose", sd["ego_pose_token"])
        assert pose["timestamp"] == sd["timestamp"]
        if sd["channel"].startswith("CAM_"):
            assert (out / sd["filename"]).read_bytes() == image
        else:
            raw = np.fromfile(out / sd["filename"], dtype="<f4").reshape(-1, 5)
            np.testing.assert_array_equal(raw[:, :3], [[3, 4, 5], [-1, 2, 3]])
            np.testing.assert_array_equal(raw[:, 4], [7, 31])
            assert np.isnan(raw[:, 3]).all()
            assert LidarPointCloud.from_file(str(out / sd["filename"])).points.shape == (4, 2)
        assert pose["translation"][1] == 47.5  # South-west map shift, not a fake city.
        if sd["next"]:
            nxt = nusc.get("sample_data", sd["next"])
            assert nxt["prev"] == sd["token"] and nxt["timestamp"] > sd["timestamp"]
    mask = nusc.map[0]["mask"]
    assert mask.is_on_mask(31, 47.5).item()
    assert not mask.is_on_mask(31, 30).item()
    extracted = extract_scene(nusc, nusc.scene[0], "vehicle-1")
    assert len(extracted.raw) == 92 and len(extracted.signals) == 20
    assert all(s.lat == 37.5665 and s.lon == 126.978 and s.speed_mps is None for s in extracted.signals)
    signals = extract_native_signals(nusc, nusc.scene[0], "vehicle-1")
    assert len(signals) == 20
    row = signal_row(signals[0])
    assert row["values_str"]["source"] == "webots"
    assert row["values_str"]["coordinate_reference"] == "wgs84"
    # Existing CLI and writer are exercised without editing their call interface.
    converted = tmp_path / "converted"
    proc = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/convert_scenes.py"),
        "--dataroot", str(out), "--version", "v1.0-webots", "--out", str(converted)],
        capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert len(list(converted.glob("*.mcap"))) == 1


@pytest.mark.parametrize("kwargs,match", [({"missing_pose": 9}, "exact sensor-time"),
                                        ({"map_present": False}, "world geometry missing")])
def test_no_fabricated_pose_or_map_and_no_partial_output(tmp_path, kwargs, match):
    state, _, _ = capture(tmp_path, **kwargs)
    out = tmp_path / "dataset"
    with pytest.raises(ValueError, match=match):
        export_webots(state, out)
    assert not out.exists()
    assert not list(tmp_path.glob(".webots-export-*"))


def test_refuses_incomplete_run_and_overwrite(tmp_path):
    state, _, _ = capture(tmp_path)
    out = tmp_path / "dataset"
    out.mkdir()
    (out / "keep").write_text("user data")
    with pytest.raises(FileExistsError):
        export_webots(state, out)
    assert (out / "keep").read_text() == "user data"
    result_path = state / "result.json"
    result = json.loads(result_path.read_text())
    result["complete"] = False
    result_path.write_text(json.dumps(result))
    with pytest.raises(ValueError, match="completed"):
        export_webots(state, tmp_path / "new")


def test_refuses_missing_raw_frames(tmp_path):
    state, _, _ = capture(tmp_path)
    path = state / "result.json"
    result = json.loads(path.read_text())
    result["sensor_counts"]["RADAR_FRONT"] += 1
    path.write_text(json.dumps(result))
    with pytest.raises(ValueError, match="incomplete recording for RADAR_FRONT"):
        export_webots(state, tmp_path / "dataset")


@pytest.mark.parametrize("payload", [b"", b"truncated", np.array([(np.inf, np.inf, np.inf, 1, 0)], dtype=LIDAR_DTYPE).tobytes()])
def test_invalid_lidar_cannot_become_a_fake_valid_cloud(payload):
    with pytest.raises(ValueError):
        lidar_to_nuscenes(payload)


def test_lossless_bgra_export_and_rerun_reader(tmp_path):
    state, _, _ = capture(tmp_path, lossless=True)
    out = tmp_path / "dataset"
    export_webots(state, out)
    nusc = NuScenes(version="v1.0-webots", dataroot=str(out), verbose=False)
    for sample in nusc.sample_data:
        if sample["channel"].startswith("CAM_"):
            assert sample["fileformat"] == "png"
            with Image.open(out / sample["filename"]) as image:
                assert image.size == (8, 6)
                assert image.getpixel((0, 0)) == (255, 0, 0, 255)
    proc = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/replay_rerun.py"),
        str(state / "run.mcap"), "--out", str(tmp_path / "raw.rrd")],
        cwd=ROOT / "exploration", capture_output=True, text=True, timeout=60,
        env=__import__("os").environ | {"PYTHONPATH": str(ROOT / "exploration")})
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert (tmp_path / "raw.rrd").stat().st_size > 1000
