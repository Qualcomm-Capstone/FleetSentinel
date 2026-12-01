"""Actual native Webots -> mTLS MQTT -> real Kafka -> application ACK, plus raw replay.

RUN_WEBOTS_INTEGRATION=1 is an explicit gate: missing Webots/Docker is a failure.
"""
import io
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import uuid

from fleetsentinel_ingest.telemetry_codec import decode_protobuf
import numpy as np
from PIL import Image
from confluent_kafka import Consumer
from mcap.reader import make_reader
from mcap.records import Metadata
from mcap.stream_reader import StreamReader
import pytest

from fleetsentinel_ingest.mqtt_bridge import Bridge
from fleetsentinel_ingest.mqtt_runtime import KafkaWriter
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.webots_source import LIDAR_DTYPE, LIDAR_ENCODING, decode_lidar
from fleetsentinel_ingest.webots_rig import profile_spec, RADARS
from tests.test_mqtt_integration import ROOT, broker, kafka, connect, until  # noqa: F401

integration_gate = pytest.mark.skipif(os.environ.get("RUN_WEBOTS_INTEGRATION") != "1",
                                      reason="explicit native Webots and Docker integration gate")


@integration_gate
@pytest.mark.parametrize("profile", ["basic", "nuscenes"])
def test_actual_webots_sensors_reach_kafka_ack_and_independent_raw_replay(broker, kafka, tmp_path, profile):
    bridge_connection = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
    writer = KafkaWriter(kafka)
    consumer = Consumer({"bootstrap.servers": kafka, "group.id": "webots-" + uuid.uuid4().hex,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe(["telemetry.records"])
    bridge = Bridge(writer, bridge_connection.publish)
    stop = threading.Event()
    errors = []

    def work():
        try:
            while not stop.wait(.005):
                bridge_connection.drain(bridge.receive)
                writer.poll()
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=work)
    thread.start()
    state = tmp_path / "webots-edge"
    # Keep each phase longer than the 1s wall-clock MQTT collection policy.
    # The small rig can run >4x faster than real time in simulation mode.
    timing = "realtime" if profile == "basic" else "simulation"
    try:
        proc = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/webots_ingest.py"),
                               "--state-dir", str(state), "--pki", str(broker[1]), "--port", str(broker[0]),
                               "--vehicle", "vehicle-1", "--profile", profile, "--timing", timing],
                              capture_output=True, text=True, timeout=650)
        assert proc.returncode == 0, proc.stdout + proc.stderr + (state / "webots.log").read_text()
        result = json.loads((state / "result.json").read_text())
        assert result["complete"] and result["motion_verified"]
        assert result["pending_ack"] == 0 and result["mode"] == "mqtt"
        specs = profile_spec(profile)
        full = profile == "nuscenes"
        expected = {name: spec["hz"] * 21 for name, spec in specs.items()}
        assert result["sensor_counts"] == expected
        assert result["counts"] == {"signal": 1260, "camera": 1512 if full else 210,
                                    "lidar": 420 if full else 210, "radar": 1365 if full else 0,
                                    "ground_truth": 42 if full else 0}
        assert result["profile"] == profile and result["timing_mode"] == timing
        assert result["capture_wall_seconds"] > 0
        assert result["displacement_m"] > 20
        assert result["lidar_finite_points_min"] > 100
        assert result["phase_speeds"]["brake"]["last_mps"] < .2
        assert not errors
        with TelemetryStore(state / "vehicle-1.sqlite", "vehicle-1") as store:
            assert store.ring_count() == 1260
            assert store.pending() == 0
        received = []

        def consumed():
            msg = consumer.poll(.1)
            if msg and not msg.error():
                assert msg.key() == b"vehicle-1"
                assert dict(msg.headers())["payload_format"] == b"protobuf-v1"
                row = decode_protobuf("signal", msg.value())
                assert row["values_str"]["source"] == "webots"
                received.append(row)
            return {(r["channel"], r["values_str"]["scenario_phase"]) for r in received} >= {
                (channel, phase) for channel in ("ego_pose", "ms_imu", "fleet_status")
                for phase in ("drive", "brake", "resume")}

        until(consumed, timeout=30)
        pose = next(r for r in received if r["channel"] == "ego_pose")
        assert pose["values_str"]["coordinate_reference"] == "wgs84"
        assert 37.56 < pose["values_num"]["lat"] < 37.57
        assert 126.97 < pose["values_num"]["lon"] < 126.99
        validate_recordings(state, profile)
    finally:
        stop.set()
        thread.join(timeout=5)
        consumer.close()
        writer.close()
        bridge_connection.close()


def validate_recordings(state, profile):
    result = json.loads((state / "result.json").read_text())
    specs = profile_spec(profile)
    full = profile == "nuscenes"
    assert result["complete"] and result["motion_verified"]
    assert result["sensor_counts"] == {name: spec["hz"] * 21 for name, spec in specs.items()}
    assert result["phase_speeds"]["brake"]["last_mps"] < .2
    assert result["displacement_m"] > 20
    files = [Path(path) for path in result["raw_files"]]
    assert len(files) == 5  # Each segment must replay without an earlier segment.
    counts = {"camera": 0, "lidar": 0, "pose": 0, "radar": 0, "ground_truth": 0}
    radar_seen = {name: [] for name in RADARS} if full else {}
    camera_images = {name: set() for name, spec in specs.items() if spec["kind"] == "camera"}
    previous = {}
    for path in files:
        with path.open("rb") as stream:
            metadata = [r for r in StreamReader(stream).records if isinstance(r, Metadata)]
            calib = json.loads(next(m for m in metadata if m.name == "fleetsentinel.raw").metadata["calibration"])
            assert set(calib) == set(specs)
            stream.seek(0)
            for _, channel, message in make_reader(stream).iter_messages():
                name = channel.topic.rsplit("/", 1)[-1]
                if channel.topic.startswith("/camera/"):
                    from fleetsentinel_ingest.raw_camera import ENCODING, unpack
                    assert channel.message_encoding in (ENCODING, "image/jpeg" if full else "image/png")
                    with (unpack(message.data).image() if channel.message_encoding == ENCODING
                          else Image.open(io.BytesIO(message.data))) as image:
                        assert image.size == ((1600, 900) if full else (320, 180))
                        assert np.asarray(image.resize((80, 45))).std() > 10
                    camera_images[name].add(hashlib.sha256(message.data).hexdigest())
                    counts["camera"] += 1
                elif channel.topic == "/lidar/LIDAR_TOP":
                    assert channel.message_encoding == LIDAR_ENCODING
                    assert channel.metadata["intensity"] == "unavailable"
                    cloud = decode_lidar(message.data)
                    assert cloud.shape == ((34560, 3) if full else (4096, 3))
                    assert np.isfinite(cloud).all(axis=1).sum() > 100
                    assert set(np.frombuffer(message.data, dtype=LIDAR_DTYPE)["layer_id"]) == set(range(32 if full else 16))
                    counts["lidar"] += 1
                elif channel.topic.startswith("/radar/"):
                    assert channel.message_encoding == "json"
                    payload = json.loads(message.data)
                    assert payload["source"] == "webots" and payload["azimuth_positive"] == "right"
                    assert "rcs" in payload["unavailable_fields"]
                    assert channel.metadata["internal_sampling_ms"] == "10"
                    for target in payload["targets"]:
                        assert all(np.isfinite(v) for v in target.values())
                        assert .5 <= target["distance_m"] <= 250
                        assert "vx_comp" not in target
                    radar_seen[name].extend(payload["targets"])
                    counts["radar"] += 1
                elif channel.topic == "/perception/objects":
                    payload = json.loads(message.data)
                    assert payload["annotation_origin"] == "simulation_ground_truth"
                    assert len(payload["objects"]) == 11
                    assert all(o["category"] == "vehicle.car" for o in payload["objects"])
                    counts["ground_truth"] += 1
                elif channel.topic == "/vehicle/signal":
                    counts["pose"] += 1
                else:
                    continue
                previous.setdefault(channel.topic, []).append(message.log_time)
        replay = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/replay_rerun.py"), str(path),
                                 "--out", str(path.with_suffix(".rrd"))],
                                cwd=ROOT / "exploration", capture_output=True, text=True, timeout=90,
                                env=os.environ | {"PYTHONPATH": str(ROOT / "exploration")})
        assert replay.returncode == 0, replay.stdout + replay.stderr
        assert path.with_suffix(".rrd").stat().st_size > 1000
    origin = min(previous["/vehicle/signal"]) - 50_000_000
    for topic, stamps in previous.items():
        if topic == "/vehicle/signal":
            hz = 20
        elif topic == "/perception/objects":
            hz = 2
        else:
            hz = specs[topic.rsplit("/", 1)[-1]]["hz"]
        ideal_ticks = [(i * 100 + hz - 1) // hz for i in range(1, 21 * hz + 1)]
        assert sorted(stamps) == [origin + tick * 10_000_000 for tick in ideal_ticks]
    assert counts == {"camera": 1512 if full else 210, "lidar": 420 if full else 210,
                      "pose": 420, "radar": 1365 if full else 0, "ground_truth": 42 if full else 0}
    assert all(len(images) > 20 for images in camera_images.values()), "camera frames must update while moving"
    if full:
        assert all(targets for targets in radar_seen.values()), "every radar must detect actual world targets"
        assert min(t["radial_speed_mps"] for t in radar_seen["RADAR_FRONT"]) < -1
        assert max(t["radial_speed_mps"] for t in radar_seen["RADAR_BACK_LEFT"]) > 1
    print("WEBOTS_RESULT=" + json.dumps(result))


@pytest.mark.skipif(os.environ.get("RUN_WEBOTS_NATIVE") != "1", reason="explicit native simulator gate")
def test_native_nuscenes_rig_and_all_recordings_without_docker(tmp_path):
    state = Path(os.environ.get("WEBOTS_NATIVE_STATE", str(tmp_path / "native-nuscenes"))).resolve()
    proc = subprocess.run([sys.executable, str(ROOT / "exploration/scripts/webots_ingest.py"),
                           "--state-dir", str(state), "--record-only", "--profile", "nuscenes",
                           "--timing", "simulation"], capture_output=True, text=True, timeout=650)
    assert proc.returncode == 0, proc.stdout + proc.stderr + (state / "webots.log").read_text()
    validate_recordings(state, "nuscenes")
