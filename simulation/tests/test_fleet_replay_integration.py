"""Real mTLS MQTT fleet; Kafka persistence completion is a controlled test double."""
from dataclasses import replace
import os
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from fleetsentinel_ingest.collection_policy import Policy
from simulation.fleet_replay import assign_vehicles
from edge.tests.fake_bridge import FakeBridge
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from simulation.tests.test_fleet_replay import load_cli, signal
from edge.tests.test_mqtt_integration import broker, connect  # noqa: F401

pytestmark = pytest.mark.skipif(os.environ.get("RUN_MQTT_INTEGRATION") != "1",
                                reason="explicit Docker integration gate")


@pytest.mark.parametrize("source", ["synthetic", "nuscenes"])
def test_multiple_vehicle_replay_over_mtls_mqtt(broker, tmp_path, source):
    cli = load_cli()
    args = SimpleNamespace(pki=broker[1], state_dir=tmp_path / "fleet", host="localhost",
                           port=broker[0], drain_timeout=15,
                           dataroot=Path(__file__).resolve().parents[2] / "data/nuscenes",
                           version="v1.0-mini", scene=None, vehicles=2)
    if source == "nuscenes":
        for version in ("v1.0-mini", "v1.0-trainval"):
            if (args.dataroot / version / "scene.json").is_file():
                args.version = version
                break
        else:
            pytest.skip("local nuScenes scene metadata is absent")
        scenes = cli.load_scenes(args)
    else:
        scenes = {name: [signal(t) for t in range(100, 1_000_101, 50_000)] for name in ("a", "b")}
    assignments = [replace(a, vehicle_id=f"vehicle-{i + 1}") for i, a in enumerate(
        assign_vehicles(scenes, 2, ramp_us=100_000))]
    connection = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
    writes, errors = [], []

    class Kafka:
        def send(self, topic, key, payload, headers, completed):
            writes.append(key)
            completed(None)

    bridge = FakeBridge(Kafka(), connection.publish)
    stop = threading.Event()
    def receive():
        try:
            while not stop.wait(0.005):
                connection.drain(bridge.receive)
        except Exception as exc:
            errors.append(exc)
    worker = threading.Thread(target=receive)
    worker.start()
    try:
        assert cli.run(args, scenes, assignments, Policy(normal_ms=1000)) == 0
        assert not errors
        assert set(writes) == {b"vehicle-1", b"vehicle-2"}
        for a in assignments:
            rows = scenes[a.scene_name]
            expected = sum(r.sensor_time >= rows[0].sensor_time + a.offset_us for r in rows)
            with TelemetryStore(args.state_dir / f"{a.vehicle_id}.sqlite", a.vehicle_id) as store:
                assert store.pending() == 0
                assert store.ring_count() == expected
    finally:
        stop.set()
        worker.join(timeout=5)
        connection.close()


def test_individual_scene_switches_to_live_on_real_operator_command(broker, tmp_path):
    import json
    import queue
    import time
    from fleetsentinel_ingest.mqtt_contract import canonical
    from fleetsentinel_ingest.agent.pipeline import EdgeRuntime
    from fleetsentinel_ingest.transmission import RawTransmissionScheduler
    from edge.tests.test_mqtt_integration import until
    from simulation.tests.test_nuscenes_stream import Dataset, setup_player

    edge = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/ack/+", "fleet/v1/vehicle-1/command"])
    bridge_connection = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
    operator = connect(broker, "command-service", ["fleet/v1/+/reported"])
    writes, reports = [], []
    class Kafka:
        def send(self, topic, key, payload, headers, completed):
            writes.append((key, payload, headers))
            completed(None)
    bridge = FakeBridge(Kafka(), bridge_connection.publish)
    try:
        with TelemetryStore(tmp_path / "edge.sqlite", "vehicle-1") as store:
            collector, raw, recorder, player = setup_player(tmp_path, store, Dataset(tmp_path))
            runtime = EdgeRuntime(collector, edge, queue.Queue())
            raw_sender = RawTransmissionScheduler(collector, recorder)
            now = time.time_ns() // 1000000
            assert player.tick(now, 0) == 3
            runtime.tick(now, 0)
            raw_sender.tick(now)
            assert store.scheduled() == 2 and store.pending() == 0
            assert not player.done and raw.pending_files() == []
            operator.publish("fleet/v1/vehicle-1/command", canonical(dict(
                command_id="live", vehicle_id="vehicle-1", type="collection_policy", version=1,
                expires_at_ms=now + 5000,
                policy={"channels": ["*"], "focus_ms": 0, "focus_until_ms": now + 4000})))
            def tick():
                runtime.tick(time.time_ns() // 1000000, time.monotonic_ns() // 1000000)
                raw_sender.tick(time.time_ns() // 1000000)
                bridge_connection.drain(bridge.receive)
                operator.drain(lambda topic, body: reports.append(json.loads(body)))
                return len(writes) == 2 and store.scheduled() == store.pending() == 0 and bool(reports)
            until(tick, timeout=4)
            assert reports[0]["status"] == "applied"
            assert collector.policy.focus_ms == 0
            assert len(raw.pending_files()) == 1
            assert not player.done  # Delivery occurred before the 20-second scene ended.
            assert {dict(w[2])["kind"] for w in writes} == {b"RECORD_KIND_SIGNAL", b"RECORD_KIND_PERCEPTION"}
            recorder.close()
    finally:
        operator.close()
        bridge_connection.close()
        edge.close()
