import io
from types import SimpleNamespace

import numpy as np
from PIL import Image
from pyquaternion import Quaternion
import pytest

from fleetsentinel_ingest.webots_source import (LIDAR_DTYPE, Scenario, calibration, decode_lidar,
                                               encode_camera, encode_lidar, encode_radar, signal_rows)
from fleetsentinel_ingest.webots_rig import CAMERAS, RADARS, SampleClock, make_world, profile_spec
import json
from pathlib import Path


def test_raw_lidar_preserves_layer_time_and_non_returns_without_inventing_intensity():
    points = [SimpleNamespace(x=1.25, y=-2, z=3, layer=4, time=1.5),
              SimpleNamespace(x=float("inf"), y=float("inf"), z=float("inf"), layer=5, time=1.5)]
    data = encode_lidar(points)
    raw = np.frombuffer(data, dtype=LIDAR_DTYPE)
    assert len(data) == 40
    assert raw["layer_id"].tolist() == [4, 5]
    assert raw["time"].tolist() == [1.5, 1.5]
    np.testing.assert_equal(decode_lidar(data)[0], [1.25, -2, 3])
    assert np.isinf(decode_lidar(data)[1]).all()
    with pytest.raises(ValueError, match="truncated"):
        decode_lidar(data[:-1])


def test_camera_png_preserves_bgra_channels_and_alpha():
    png = encode_camera(bytes([10, 20, 30, 255, 1, 2, 3, 128]), 2, 1)
    with Image.open(io.BytesIO(png)) as image:
        assert list(image.get_flattened_data()) == [(30, 20, 10, 255), (3, 2, 1, 128)]
    with pytest.raises(ValueError):
        encode_camera(b"short", 2, 1)


def test_camera_optical_axes_and_lidar_extrinsics():
    pose = np.eye(4)
    pose[:3, 3] = [1, 2, 3]
    cam = calibration("CAM_FRONT", pose, width=320, height=180, fov=1.2)
    rotation = Quaternion(cam["rotation"]).rotation_matrix
    np.testing.assert_allclose(rotation @ [0, 0, 1], [1, 0, 0], atol=1e-9)
    np.testing.assert_allclose(rotation @ [1, 0, 0], [0, -1, 0], atol=1e-9)
    np.testing.assert_allclose(rotation @ [0, 1, 0], [0, 0, -1], atol=1e-9)
    assert cam["translation"] == [1, 2, 3]
    assert cam["camera_intrinsic"][0][0] == pytest.approx(320 / (2 * np.tan(.6)))
    np.testing.assert_allclose(Quaternion(calibration("LIDAR_TOP", pose)["rotation"]).rotation_matrix, np.eye(3))


def test_motion_signals_use_gps_not_wheel_speed_and_explicit_simulator_origin():
    kwargs = dict(scene_id="webots-test", stamp=123456, phase="brake", gps=[0, 127, 30],
                  speed=0, acceleration=[0, 0, 9.81], gyro=[0, 0, 0], rpy=[0, 0, 0], position=[1, 2, 3])
    pose, imu, status = signal_rows(**kwargs)
    assert pose["values_num"]["lat"] == 0
    assert pose["values_str"]["coordinate_reference"] == "wgs84"
    assert "translation" not in pose["values_vec"]
    assert status["values_num"]["planned_stop"] == 1
    assert status["values_str"]["monitor_origin"] == "simulation_scenario"
    assert imu["values_str"]["angular_velocity_unit"] == "rad/s"
    with pytest.raises(ValueError):
        signal_rows(**(kwargs | {"gps": [91, 127, 30]}))
    with pytest.raises(ValueError):
        signal_rows(**(kwargs | {"speed": float("nan")}))


@pytest.mark.parametrize("kwargs", [{"speed_kmh": 100}, {"drive_seconds": float("nan")},
                                    {"brake_seconds": 0}, {"drive_seconds": 100}, {"drive_seconds": .12}])
def test_scenario_rejects_invalid_or_out_of_road_runs(kwargs):
    with pytest.raises(ValueError):
        Scenario(**kwargs)


@pytest.mark.parametrize("hz,expected_gaps", [(12, {8, 9}), (13, {7, 8}), (20, {5})])
def test_sampling_rate_has_no_long_term_drift_and_never_backdates_measurements(hz, expected_gaps):
    clock = SampleClock(hz)
    ticks = []
    for i in range(21 * hz):
        due = clock.due_tick
        ticks.append(due)
        ideal_ms = (i + 1) * 1000 / hz
        assert -1e-9 <= due * 10 - ideal_ms < 10
        gap = clock.advance()
        assert gap == (clock.due_tick - due) * 10
    assert ticks[-1] == 2100
    assert set(np.diff(ticks)) == expected_gaps


def test_nuscenes_profile_matches_channel_counts_and_dimensions_without_fabricated_radar_fields():
    specs = profile_spec("nuscenes")
    assert set(specs) == set(CAMERAS) | set(RADARS) | {"LIDAR_TOP"}
    assert len(CAMERAS) == 6 and len(RADARS) == 5
    for name in CAMERAS:
        assert (specs[name]["width"], specs[name]["height"], specs[name]["hz"]) == (1600, 900, 12)
    assert specs["LIDAR_TOP"]["layers"] == 32 and specs["LIDAR_TOP"]["hz"] == 20
    assert all(specs[name]["hz"] == 13 for name in RADARS)
    payload = json.loads(encode_radar([SimpleNamespace(distance=10, azimuth=.3, speed=-2, receiver_power=-40)]))
    assert payload["targets"] == [{"distance_m": 10, "azimuth_rad": .3, "radial_speed_mps": -2,
                                   "received_power_dbm": -40}]
    assert "rcs" in payload["unavailable_fields"] and "vx_comp" in payload["unavailable_fields"]
    assert json.loads(encode_radar([]))["targets"] == []


def test_nuscenes_world_mounts_distinct_sensors_and_preserves_basic_world():
    base = (Path(__file__).parents[1] / "simulation/webots/worlds/fleet_sensors.wbt").read_text()
    assert make_world(base, "basic") == base
    world = make_world(base, "nuscenes")
    for name in profile_spec("nuscenes"):
        assert world.count(f"DEF {name} ") == 1
    assert "radarCrossSection 100" in world
    assert "type \"rotating\" defaultFrequency 20" in world
    proto_path = Path(__file__).resolve().parents[1] / "simulation/webots/protos/SensorVehicle.proto"
    assert f'EXTERNPROTO "{proto_path}"' in world
    assert "SensorVehicle {" in world
    proto = proto_path.read_text()
    assert "PROTO SensorVehicle [" in proto
    assert "radarCrossSection IS radarCrossSection" in proto
    assert "Licensed for use only with Webots" in proto
    assert "webots://" not in proto  # Remote assets are not shipped in the macOS app.


def test_full_resolution_jpeg_output_is_rgb():
    bgra = bytes([30, 80, 170, 255]) * (1600 * 900)
    image = Image.open(io.BytesIO(encode_camera(bgra, 1600, 900, "image/jpeg")))
    assert image.mode == "RGB" and image.size == (1600, 900) and image.format == "JPEG"
    assert np.max(np.abs(np.asarray(image)[0, 0].astype(int) - [170, 80, 30])) <= 3
