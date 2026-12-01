"""Opt-in native capture -> export -> stock devkit -> existing MCAP/Rerun CLI."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from mcap.reader import make_reader
import numpy as np
from nuscenes.nuscenes import NuScenes
from nuscenes.utils.data_classes import LidarPointCloud
import pytest

from fleetsentinel_ingest.nuscenes_source import extract_native_signals, extract_scene
from fleetsentinel_ingest.webots_export import export_webots

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.skipif(os.environ.get("RUN_WEBOTS_EXPORT_INTEGRATION") != "1",
                    reason="explicit native Webots export integration gate")
def test_native_export_and_existing_cli_roundtrip(tmp_path):
    # A caller may validate an already completed native run. By default this test
    # runs the real simulator, never a mocked controller or generated fixture.
    supplied = os.environ.get("WEBOTS_EXPORT_CAPTURE")
    state = Path(supplied).resolve() if supplied else tmp_path / "capture"
    if not supplied:
        proc = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/webots_ingest.py"),
            "--state-dir", str(state), "--record-only", "--profile", "nuscenes", "--timing", "simulation"],
            capture_output=True, text=True, timeout=650)
        assert proc.returncode == 0, proc.stdout + proc.stderr
    result = json.loads((state / "result.json").read_text())
    assert result["complete"] and result["motion_verified"]
    assert result["simulation_seconds"] == 21 and result["displacement_m"] > 20
    assert result["counts"] == dict(signal=1260, camera=1512, lidar=420, radar=1365, ground_truth=42)
    out = tmp_path / "dataset"
    report = export_webots(state, out)
    assert report["sample_count"] == 43 and report["sample_data_count"] == 1932
    assert len(report["source_files"]) == 5
    for source in report["source_files"]:
        with (out / source["filename"]).open("rb") as stream:
            assert hashlib.file_digest(stream, "sha256").hexdigest() == source["sha256"]
    nusc = NuScenes(version="v1.0-webots", dataroot=str(out), verbose=False)
    extracted = extract_scene(nusc, nusc.scene[0], "vehicle-1")
    native = extract_native_signals(nusc, nusc.scene[0], "vehicle-1")
    assert len(extracted.raw) == 1932 and len(native) == 420
    assert all(r.values["source"] == "webots" for r in native)
    assert all(37.56 < r.lat < 37.57 and 126.97 < r.lon < 126.99 for r in extracted.signals)
    sample = nusc.sample[len(nusc.sample) // 2]
    # The real devkit projection API uses poses/intrinsics and unmodified binary
    # readers. No all-NaN radar shim or synthetic intensity is supplied.
    points, depths, image = nusc.explorer.map_pointcloud_to_image(
        sample["data"]["LIDAR_TOP"], sample["data"]["CAM_FRONT"])
    assert image.size == (1600, 900) and points.shape[1] > 10
    assert np.isfinite(points).all() and np.isfinite(depths).all()
    multi, times = LidarPointCloud.from_file_multisweep(nusc, sample, "LIDAR_TOP", "LIDAR_TOP", nsweeps=3)
    assert multi.nbr_points() > 100 and np.isfinite(multi.points[:3]).all()
    assert np.isnan(multi.points[3]).all() and np.isfinite(times).all()
    converted = tmp_path / "roundtrip"
    proc = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/convert_scenes.py"),
        "--dataroot", str(out), "--version", "v1.0-webots", "--out", str(converted)],
        capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    mcap = next(converted.glob("*.mcap"))
    counts = {"camera": 0, "lidar": 0, "signal": 0}
    with mcap.open("rb") as stream:
        for _, channel, message in make_reader(stream).iter_messages():
            if channel.topic.startswith("/camera/"):
                counts["camera"] += 1
            elif channel.topic.startswith("/lidar/"):
                cloud = np.frombuffer(message.data, dtype="<f4").reshape(-1, 5)
                assert np.isnan(cloud[:, 3]).all()
                counts["lidar"] += 1
            elif channel.topic == "/vehicle/signal":
                counts["signal"] += 1
    assert counts == dict(camera=1512, lidar=420, signal=420)
    replay = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/replay_rerun.py"), str(mcap),
        "--out", str(tmp_path / "replay.rrd")], capture_output=True, text=True, timeout=120)
    assert replay.returncode == 0, replay.stdout + replay.stderr
    assert "invalid value" not in replay.stderr
    assert (tmp_path / "replay.rrd").stat().st_size > 1000
    evidence = dict(capture_run_id=result["run_id"], validation=report["validation"],
                    roundtrip_counts=counts, devkit_projection_points=points.shape[1],
                    devkit_multisweep_points=multi.nbr_points(), rerun=True)
    (tmp_path / "validation.json").write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence, indent=2))
