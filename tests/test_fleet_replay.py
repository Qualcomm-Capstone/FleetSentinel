"""Fleet timing, identity isolation, admission pressure, and application ACKs."""
import importlib.util
import json
from pathlib import Path
import queue
from types import SimpleNamespace

import pytest

from fleetsentinel_ingest.collection_policy import Collector, Policy
from fleetsentinel_ingest.fleet_replay import Assignment, ReplayFeed, assign_vehicles, drained
from fleetsentinel_ingest.mqtt_contract import Batch, ack_for, canonical
from fleetsentinel_ingest.mqtt_runtime import EdgeRuntime
from fleetsentinel_ingest.telemetry_store import TelemetryStore


def signal(t, channel="ego_pose"):
    return SimpleNamespace(sensor_time=t, scene_id="source-scene", channel=channel,
                           values={"lat": 1.0, "translation": [1, 2, 3]})


def test_seeded_assignment_uses_distinct_scenes_and_spreads_starts():
    scenes = {name: [signal(100), signal(10_000_100)] for name in ("a", "b", "c", "d")}
    first = assign_vehicles(scenes)
    assert first == assign_vehicles(dict(reversed(list(scenes.items()))))
    assert len({a.vehicle_id for a in first}) == len({a.scene_name for a in first}) == 4
    assert len({a.offset_us for a in first}) == 4
    assert [a.delay_us for a in first] == [0, 1_000_000, 2_000_000, 3_000_000]
    assert all(0 <= a.offset_us <= 5_000_000 for a in first)


def test_single_short_scene_can_be_reused_without_invalid_offsets():
    assignments = assign_vehicles({"short": [signal(10), signal(12)]})
    assert all(a.scene_name == "short" and a.offset_us <= 1 for a in assignments)
    with pytest.raises(ValueError):
        assign_vehicles({})
    with pytest.raises(ValueError):
        assign_vehicles({"empty": []})


def test_offset_clock_translation_preserves_native_cross_channel_spacing():
    rows = [signal(100), signal(110, "ms_imu"), signal(113, "pose"), signal(130)]
    samples = queue.Queue(maxsize=128)
    feed = ReplayFeed(rows, samples, offset_us=5, epoch_us=1_000_000, start_us=500)
    feed.fill(504)
    assert samples.empty()
    feed.fill(505)
    first = json.loads(samples.get_nowait())
    feed.fill(508)
    second = json.loads(samples.get_nowait())
    assert first["sensor_time"] == first["log_time"] == 1_000_005
    assert second["sensor_time"] - first["sensor_time"] == 3
    assert first["channel"] == "ms_imu" and second["channel"] == "pose"
    assert first["scene_id"] == "source-scene"
    assert rows[1].sensor_time == 110  # Shared source stays unchanged.
    assert "vehicle_id" not in first
    feed.fill(525)
    assert feed.done
    assert samples.qsize() == 1
    feed.fill(50_000)
    assert samples.qsize() == 1  # Never wraps back to a different position/time.


def test_bounded_feeder_retains_unaccepted_source_and_reports_lag():
    samples = queue.Queue(maxsize=1)
    feed = ReplayFeed([signal(10), signal(20)], samples, offset_us=0, epoch_us=100, start_us=0)
    feed.fill(100)
    assert not feed.done
    assert feed.index == feed.enqueued == 1
    samples.get_nowait()
    feed.fill(200)
    assert feed.done and feed.enqueued == 2
    assert json.loads(samples.get_nowait())["sensor_time"] == 110
    assert feed.max_lag_us == 190


class Connection:
    def __init__(self, *args):
        self.sent, self.incoming = [], []
        self.closed = False

    def start(self):
        pass

    def publish(self, topic, payload):
        self.sent.append((topic, payload))

    def drain(self, callback):
        while self.incoming:
            callback(*self.incoming.pop(0))

    def close(self):
        self.closed = True


def test_fleet_uses_real_outbox_and_only_application_ack_drains_each_vehicle(tmp_path):
    for vehicle in ("vehicle-0001", "vehicle-0002"):
        path = tmp_path / f"{vehicle}.sqlite"
        with TelemetryStore(path, vehicle) as store:
            connection = Connection()
            runtime = EdgeRuntime(Collector(store), connection, queue.Queue(maxsize=128))
            feed = ReplayFeed([signal(100)], runtime.samples, offset_us=0, epoch_us=1000000, start_us=0)
            feed.fill(0)
            runtime.tick(1000, 1000)
            assert feed.done and not drained(runtime)
            assert connection.sent == []
            assert store.scheduled() == 1
            runtime.tick(11000, 11000)
            topic, wire = connection.sent[0]
            assert topic == f"fleet/v1/{vehicle}/up/status"
            batch = Batch.parse(wire, topic)
            runtime.tick(11001, 11001)
            assert not drained(runtime)  # MQTT publish is not a storage ACK.
            connection.incoming.append((f"fleet/v1/{vehicle}/ack/status", canonical(ack_for(batch))))
            runtime.tick(11002, 11002)
            assert drained(runtime)
            assert store.ring_count() == 1


def load_cli():
    path = Path(__file__).resolve().parents[1] / "simulation" / "scripts/replay_fleet.py"
    spec = importlib.util.spec_from_file_location("replay_fleet_cli", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_runner_timeout_reports_incomplete_and_keeps_unacknowledged_data(tmp_path, monkeypatch, capsys):
    cli = load_cli()
    for name in ("ca.crt", "vehicle-0001.crt", "vehicle-0001.key"):
        (tmp_path / name).touch()
    connections = []
    def connect(*args):
        connection = Connection()
        connections.append(connection)
        return connection
    monkeypatch.setattr(cli, "Connection", connect)
    args = SimpleNamespace(pki=tmp_path, state_dir=tmp_path / "state", host="localhost",
                           port=8883, drain_timeout=0)
    assert cli.run(args, {"scene": [signal(100)]},
                   [Assignment("vehicle-0001", "scene", 0, 0)], Policy()) == 2
    assert all(c.closed for c in connections)
    assert '"complete": false' in capsys.readouterr().out
    with TelemetryStore(args.state_dir / "vehicle-0001.sqlite", "vehicle-0001") as store:
        assert store.scheduled() == 1
        assert store.ring_count() == 1


def test_preflight_checks_all_certificates_before_creating_state(tmp_path):
    cli = load_cli()
    args = SimpleNamespace(pki=tmp_path, state_dir=tmp_path / "state")
    with pytest.raises(ValueError, match="missing MQTT"):
        cli.run(args, {}, [Assignment("vehicle-0001", "scene", 0, 0)], Policy())
    assert not args.state_dir.exists()


@pytest.mark.parametrize("value", ["nan", "inf", "-1"])
def test_cli_rejects_invalid_timing(value):
    import argparse
    with pytest.raises(argparse.ArgumentTypeError):
        load_cli().seconds(value)
