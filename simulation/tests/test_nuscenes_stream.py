"""Prove frame admission before scene EOF, restart, and policy-driven delivery."""
import json
import subprocess
import sys
from pathlib import Path

import pytest
from mcap.reader import make_reader

from fleetsentinel_ingest.collection_policy import Collector, Policy
from simulation.nuscenes.nuscenes_player import iter_scene_events, scene_calibration
from simulation.nuscenes.nuscenes_runtime import SceneReplay
from fleetsentinel_ingest.proto.ingest_pb2 import VehicleSignal
from fleetsentinel_ingest.clips.recorder import RawRecorder
from fleetsentinel_ingest.clips.store import RawStore
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.transmission import RawTransmissionScheduler, TransmissionScheduler


class Dataset:
    def __init__(self, root):
        self.scene = dict(token="scene-id", name="scene-0001", log_token="log",
                          first_sample_token="first", last_sample_token="last")
        self.tables = {"log": {"log": {"location": "boston-seaport"}},
                       "sample": {}, "sample_data": {}, "ego_pose": {},
                       "calibrated_sensor": {"calib": dict(translation=[0, 0, 0], rotation=[1, 0, 0, 0],
                                                            camera_intrinsic=[])},
                       "sample_annotation": {}, "visibility": {"vis": {"level": "v80-100"}}}
        for i, t in enumerate((1000000, 1050000, 21000000)):
            self.tables["sample_data"][str(i)] = dict(timestamp=t, ego_pose_token=str(i),
                calibrated_sensor_token="calib", filename=f"{i}.bin", is_key_frame=i != 1,
                next=str(i + 1) if i < 2 else "")
            self.tables["ego_pose"][str(i)] = dict(timestamp=t, translation=[i, 0, 0], rotation=[1, 0, 0, 0])
            (root / f"{i}.bin").write_bytes(f"frame-{i}".encode())
        for name, index, next_token in (("first", 0, "last"), ("last", 2, "")):
            self.tables["sample"][name] = dict(token=name, timestamp=(1000000, 21000000)[index // 2],
                                                data={"LIDAR_TOP": str(index)}, anns=[name], next=next_token)
            self.tables["sample_annotation"][name] = dict(instance_token="car", category_name="vehicle.car",
                attribute_tokens=[], visibility_token="vis", num_lidar_pts=3, num_radar_pts=1,
                translation=[index, 0, 0], size=[2, 4, 1], rotation=[1, 0, 0, 0])

    def get(self, table, token):
        return self.tables[table][token]


def setup_player(root, store, dataset):
    collector = Collector(store, Policy(channels=("*",), normal_ms=10_000, focus_ms=0))
    raw = RawStore(store, root / "raw", clock_us=lambda: 1000000)
    recorder = RawRecorder(raw, calibration=scene_calibration(dataset, dataset.scene),
                           upload_all=True, rotation_us=3600000000)
    player = SceneReplay(iter_scene_events(dataset, dataset.scene, "v1"), collector, recorder,
                         source_id="test:scene-id", dataroot=root, epoch_us=1000000, monotonic_us=0)
    return collector, raw, recorder, player


def raw_messages(raw, topic="/lidar/LIDAR_TOP"):
    result = []
    for item in raw.pending_files():
        with item["path"].open("rb") as fp:
            result.extend((m.log_time // 1000, c.topic, m.data)
                          for _, c, m in make_reader(fp).iter_messages(topics=[topic]))
    return sorted(result)


def test_individual_events_are_durable_before_end_and_uploaded_by_separate_timers(tmp_path):
    dataset = Dataset(tmp_path)
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        collector, raw, recorder, player = setup_player(tmp_path, store, dataset)
        raw_sender, sender = RawTransmissionScheduler(collector, recorder), TransmissionScheduler(collector)
        assert player.tick(1000, 0) == 3  # pose, object, one LiDAR scan
        assert not player.done
        assert store.ring_count() == store.scheduled() == 2
        assert raw.diagnostics()["file_states"]["OPEN"] == 1
        assert raw.pending_files() == []  # Not yet eligible for upload, but already fsynced.
        raw_sender.tick(1000)
        assert sender.tick(1000) == 0
        player.tick(1050, 50000)
        assert store.scheduled() == 3
        # No new sensor input is needed to release the first 10s upload window.
        raw_sender.tick(11000)
        assert sender.tick(11000) == 3
        assert raw_messages(raw) == [(1000000, "/lidar/LIDAR_TOP", b"frame-0"),
                                     (1050000, "/lidar/LIDAR_TOP", b"frame-1")]
        signals = raw_messages(raw, "/context/signal")
        assert [(stamp, VehicleSignal.FromString(data).sensor_time) for stamp, _, data in signals] == [
            (1000000, 1000000), (1050000, 1050000)]
        assert all(VehicleSignal.FromString(data).channel == "ego_pose" for _, _, data in signals)
        assert not player.done
        assert {r.kind for r in store.batch("status").records} == {"signal", "perception"}
        player.tick(21000, 20000000)
        assert player.done
        assert len(raw_messages(raw)) == 3


def test_crash_recovers_raw_frame_and_resumes_after_committed_individual_cursor(tmp_path):
    Dataset(tmp_path)
    program = """
import os, sys
from pathlib import Path
from simulation.tests.test_nuscenes_stream import Dataset, setup_player
from fleetsentinel_ingest.telemetry_store import TelemetryStore
root=Path(sys.argv[1]); dataset=Dataset(root)
store=TelemetryStore(root/'edge.sqlite', 'v1')
c, raw, recorder, player=setup_player(root, store, dataset)
assert player.tick(1000, 0)==3
os._exit(73)
"""
    assert subprocess.run([sys.executable, "-c", program, str(tmp_path)]).returncode == 73
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c, raw, recorder, player = setup_player(tmp_path, store, Dataset(tmp_path))
        assert store.scheduled() == 2
        assert raw_messages(raw) == [(1000000, "/lidar/LIDAR_TOP", b"frame-0")]
        assert player.tick(2000, 0) == 2  # Next 50ms pose/scan, no repeat of committed data.
        player.tick(22000, 20000000)
        assert player.done
        assert store.scheduled() == 5
        assert [x[2] for x in raw_messages(raw)] == [b"frame-0", b"frame-1", b"frame-2"]
        assert json.loads(store.get_meta("scene_replay"))["complete"]


def test_future_raw_file_is_not_read_before_its_timestamp(tmp_path):
    dataset = Dataset(tmp_path)
    (tmp_path / "2.bin").unlink()
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c, raw, recorder, player = setup_player(tmp_path, store, dataset)
        assert player.tick(1000, 0) == 3
        assert player.tick(1050, 50000) == 2
        assert not player.done
        recorder.close()


def test_sensor_reader_preserves_in_dataset_links_and_rejects_escapes(tmp_path):
    from simulation.nuscenes.nuscenes_player import SensorEvent, open_sensor_files

    root = tmp_path / "dataset"
    frames = root / "samples" / "front"
    frames.mkdir(parents=True)
    (frames / "frame.jpg").write_bytes(b"frame")
    (root / "alias").symlink_to(frames, target_is_directory=True)
    (frames / "link.jpg").symlink_to("frame.jpg")
    (root / "outside").symlink_to(tmp_path, target_is_directory=True)
    with open_sensor_files(root) as reader:
        for name in ("samples/front/frame.jpg", "samples/front/link.jpg", "alias/frame.jpg"):
            assert reader(SensorEvent(0, "raw", "camera", filename=name)) == b"frame"
        with pytest.raises(ValueError, match="escapes dataset"):
            reader(SensorEvent(0, "raw", "camera", filename="outside/other"))


def test_due_batch_retries_a_prefix_and_resumes_at_the_committed_cursor(tmp_path):
    from simulation.nuscenes.nuscenes_player import SensorEvent
    from fleetsentinel_ingest.telemetry_store import CapacityError

    row = dict(scene_id="test", channel="bus", values_num={}, values_str={}, values_vec={})
    events = [SensorEvent(t, "signal", "bus", row=row) for t in (1, 2, 3, 1000)]

    def player(store):
        return SceneReplay(events, Collector(store), RawRecorder(RawStore(store, tmp_path / "raw")),
                           source_id="test", dataroot=tmp_path, epoch_us=1, monotonic_us=0)

    path = tmp_path / "edge.sqlite"
    with TelemetryStore(path, "v1") as store:
        replay = player(store)
        save = store.set_meta
        attempted = []

        def full(key, value):
            if key == "scene_replay":
                attempted.append(json.loads(value)["cursor"])
                if attempted[-1] > 0:
                    raise CapacityError("checkpoint full")
            save(key, value)

        store.set_meta = full
        assert replay.tick(1000, 10) == 1
        assert replay.blocked and attempted[0] == 2
        assert store.ring_count() == 1
        assert json.loads(store.get_meta("scene_replay"))["cursor"] == 0
    with TelemetryStore(path, "v1") as store:
        replay = player(store)
        assert replay.tick(1001, 10) == 2
        assert not replay.done
        assert replay.tick(1002, 2000) == 1
        assert store.ring_count() == 4 and replay.done
        stamps = store.db.execute("SELECT sensor_time_us FROM ring ORDER BY id").fetchall()
        assert stamps == [(1,), (2,), (3,), (1000,)]


def test_raw_focus_seals_current_partial_without_waiting_for_normal_timer(tmp_path):
    dataset = Dataset(tmp_path)
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c, raw, recorder, player = setup_player(tmp_path, store, dataset)
        sender = RawTransmissionScheduler(c, recorder)
        player.tick(1000, 0)
        sender.tick(1000)
        c.clock = lambda: 1100
        assert c.command(dict(command_id="live", vehicle_id="v1", type="collection_policy", version=1,
                              expires_at_ms=5000, policy={"channels": ["*"], "focus_ms": 0,
                                                          "focus_until_ms": 4000}))["status"] == "applied"
        sender.tick(1100)
        assert len(raw.pending_files()) == 1
        player.tick(1100, 50000)
        sender.tick(1100)
        # The next frame is durable now, without another multipart job per tick.
        assert recorder.durable_messages == 4
        assert len(raw.pending_files()) == 1
        sender.tick(2099)
        assert len(raw.pending_files()) == 1
        sender.tick(2100)
        assert len(raw.pending_files()) == 2
        assert [entry[2] for entry in raw_messages(raw)] == [b"frame-0", b"frame-1"]


def test_stream_reaches_kafka_bridge_and_object_uploader_with_matching_receipts(tmp_path):
    import hashlib
    import queue
    from fleetsentinel_ingest.agent.pipeline import EdgeRuntime
    from edge.tests.fake_bridge import FakeBridge
    from fleetsentinel_ingest.clips.upload import ClipUploader
    from edge.tests.test_mqtt_edge_runtime import FakeConnection
    from edge.tests.test_mqtt_collection import FakeKafka
    from edge.tests.test_clip_upload import Transport

    dataset = Dataset(tmp_path)
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c, raw, recorder, player = setup_player(tmp_path, store, dataset)
        connection, kafka = FakeConnection(), FakeKafka()
        runtime = EdgeRuntime(c, connection, queue.Queue())
        player.tick(1000, 0)
        runtime.tick(1000, 1000)
        assert connection.sent == []
        player.tick(1050, 50000)
        player.tick(21000, 20000000)
        runtime.tick(31000, 31000)
        bridge = FakeBridge(kafka, lambda topic, payload: connection.incoming.put((topic, payload)))
        for topic, payload in connection.sent:
            bridge.receive(topic, payload)
        assert len(kafka.writes) == store.pending() == 5
        for write in kafka.writes:
            write[-1](None)
        runtime.tick(31001, 31001)
        assert store.pending() == store.scheduled() == 0
        assert {dict(w[3])["kind"] for w in kafka.writes} == {b"RECORD_KIND_SIGNAL", b"RECORD_KIND_PERCEPTION"}

        file = raw.pending_files()[0]
        transport = Transport()
        transport.final = "COMPLETED"
        worker = ClipUploader(store, raw, transport, clock_us=lambda: 1000000)
        for _ in range(4):
            worker.step()
        uploaded = b"".join(data for _, data in transport.puts)
        assert hashlib.sha256(uploaded).hexdigest() == file["sha256"]
        assert not raw.pending_files()
        assert raw.diagnostics()["pinned_files"] == 0


def test_full_checkpoint_journal_retries_without_appending_raw_frame_again(tmp_path):
    from simulation.nuscenes.nuscenes_player import SensorEvent
    from fleetsentinel_ingest.telemetry_store import CapacityError
    (tmp_path / "one.bin").write_bytes(b"one")
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c = Collector(store)
        raw = RawStore(store, tmp_path / "raw")
        recorder = RawRecorder(raw, upload_all=True)
        events = [SensorEvent(t, "raw", "/lidar/LIDAR_TOP", filename="one.bin")
                  for t in (1000000, 21000000)]
        player = SceneReplay(events, c, recorder, source_id="test", dataroot=tmp_path,
                             epoch_us=1000000, monotonic_us=0)
        save = store.set_meta
        def full(key, value):
            if key == "scene_replay":
                raise CapacityError("checkpoint full")
            save(key, value)
        store.set_meta = full
        assert player.tick(1000, 0) == 0
        assert player.blocked and recorder.durable_messages == 1
        assert player.tick(1000, 0) == 0
        assert recorder.durable_messages == 1
        store.set_meta = save
        assert player.tick(1000, 0) == 1
        recorder.close()
        assert raw_messages(raw) == [(1000000, "/lidar/LIDAR_TOP", b"one")]


def test_braking_latches_once_and_preserves_incident_sample(tmp_path):
    from simulation.nuscenes.nuscenes_player import SensorEvent

    def pose(stamp, acceleration):
        row = dict(scene_id="scene", channel="pose", sensor_time=stamp, log_time=stamp,
                   values_num={}, values_vec={"accel": [acceleration, 0, 0]}, values_str={})
        return SensorEvent(stamp, "signal", "pose", row=row)

    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1_200_000)
        collector = Collector(store, raw_store=raw)
        recorder = RawRecorder(raw, upload_all=True)
        events = [pose(1_000_000, -1), pose(1_010_000, -4), pose(1_020_000, -4)]
        player = SceneReplay(events, collector, recorder, source_id="test", dataroot=tmp_path,
                             epoch_us=1_000_000, monotonic_us=0)
        assert player.tick(1020, 20_000) == 3
        assert store.pending("event") == 1
        stamps = [stamp for stamp, _, _ in raw_messages(raw, "/context/signal")]
        assert stamps == [1_000_000, 1_010_000]
        assert store.db.execute("SELECT event_us FROM raw_anomaly_episodes").fetchall() == [(1_010_000,)]
