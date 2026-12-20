import json

from fleetsentinel_ingest.collection_policy import Collector, Policy
from fleetsentinel_ingest.live.sessions import LiveSessions
from simulation.nuscenes.nuscenes_player import SensorEvent
from simulation.nuscenes.nuscenes_runtime import SceneReplay
from fleetsentinel_ingest.clips.exports import RawExports
from fleetsentinel_ingest.clips.recorder import RawRecorder
from fleetsentinel_ingest.clips.store import RawStore
from fleetsentinel_ingest.telemetry_codec import protobuf_bytes
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from edge.tests.test_raw_exports import messages


def observe(collector, stamp, size=100):
    collector.observe(dict(scene_id="scene", channel="ego_pose", sensor_time=stamp,
        log_time=stamp, values_num={}, values_vec={}, values_str={"diagnostic": "x" * size}), now_ms=stamp)


def save(rid, start=100, end=301, mode="analysis"):
    return dict(command_id=rid, mode=mode, camera="CAM_FRONT", start_us=start, end_us=end)


def test_incident_context_cannot_exhaust_shared_acquisition_database(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1", max_db_bytes=512 * 1024,
                        max_ring_bytes=120_000) as store:
        raw = RawStore(store, tmp_path / "raw", max_bytes=100_000_000,
                       incident_max_bytes=50_000_000, clock_us=lambda: 1_000_000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        collector = Collector(store, Policy(delivery_mode="sampled", channels=("unused",)))
        observe(collector, 100, size=99_900)
        exports = RawExports(raw)
        with store.atomic():
            store.set_meta("live_desired", json.dumps(dict(channels=[{}], expires_at_ms=1_000_000)))
        for n in range(3):
            result = exports.request(save(f"analysis-{n}"))
            assert result["state"] == "REJECTED" and result["reason_code"] == "CONTEXT_CAPACITY"
        assert not exports.step()
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_context").fetchone()[0] == 0
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_context_refs").fetchone()[0] == 0
        observe(collector, 400, size=99_900)  # Formerly SQLITE_FULL after two accepted copies.
        recorder.append(400, "/camera/CAM_FRONT", b"recording-continues")
        recorder.close()
        assert recorder.durable_messages == 2


def test_overlapping_context_requests_share_exact_snapshot_through_restart_and_pruning(tmp_path):
    path = tmp_path / "edge.sqlite"
    with TelemetryStore(path, "v1", max_ring_bytes=1000) as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 10_000_000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        collector = Collector(store, Policy(delivery_mode="sampled", channels=("unused",)))
        for t in (99, 100, 300, 301):
            observe(collector, t)
        expected = list(store.db.execute("SELECT sensor_time_us,payload FROM ring WHERE sensor_time_us>=100 AND sensor_time_us<301 ORDER BY sensor_time_us"))
        expected = [(stamp, protobuf_bytes(payload)) for stamp, payload in expected]
        exports = RawExports(raw)
        for rid in ("one", "two"):
            assert exports.request(save(rid))["state"] == "QUEUED"
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_context").fetchone()[0] == 0
        assert store.db.execute("SELECT COUNT(DISTINCT record_id) FROM raw_export_context_refs").fetchone()[0] == 2
        for t in range(1000, 1020):
            observe(collector, t)
        assert store.db.execute("SELECT COUNT(*) FROM ring WHERE sensor_time_us IN (100,300)").fetchone()[0] == 2
    with TelemetryStore(path, "v1", max_ring_bytes=1000) as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 10_000_000)
        exports = RawExports(raw)
        inputs = exports._input_messages
        def fail_copy(*args):
            for message in inputs(*args):
                yield message
                raise OSError("injected analysis extraction failure")
        exports._input_messages = fail_copy
        assert exports.step()
        assert exports.status("one")["state"] == "FAILED"
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_context_refs").fetchone()[0] == 4
        exports._input_messages = inputs
        assert exports.retry("one")["state"] == "QUEUED"
        assert exports.step()
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_context_refs").fetchone()[0] == 2
        assert exports.step()
        for rid in ("one", "two"):
            files = [f for f in raw.pending_files() if f["id"] in exports.status(rid)["file_ids"]]
            actual = [(stamp, data) for stamp, topic, data in messages(files) if topic == "/context/signal"]
            assert actual == expected
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_context_refs").fetchone()[0] == 0


def test_low_metadata_headroom_rejects_export_but_small_acquisition_can_continue(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1", max_db_bytes=512 * 1024) as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        exports = RawExports(raw)
        with store.atomic():
            store.set_meta("existing_work", "x" * 210_000)
        status = exports.request(save("blocked", mode="video"))
        assert status["state"] == "REJECTED" and status["reason_code"] == "METADATA_CAPACITY"
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_inputs").fetchone()[0] == 0
        store.record_local(b"new-observation" * 1000, 1000)
        assert store.ring_count() == 1


def test_video_coverage_ignores_other_sensors_and_detects_internal_camera_gap(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 20_000_000)
        recorder = RawRecorder(raw)
        for stamp, topic in ((0, "/lidar/LIDAR_TOP"), (5_000_000, "/camera/CAM_FRONT"),
                             (5_100_000, "/camera/CAM_FRONT"), (8_000_000, "/camera/CAM_FRONT"),
                             (9_000_000, "/lidar/LIDAR_TOP")):
            recorder.append(stamp, topic, b"original")
        recorder.close()
        exports = RawExports(raw)
        pending = exports.request(save("video", 0, 9_000_001, "video"))
        assert pending["coverage"] == [[5_000_000, 5_100_001], [8_000_000, 8_000_001]]
        assert exports.step()
        status = exports.status("video")
        assert status["coverage"] == pending["coverage"] and status["partial"]
        assert status["missing"] == [[0, 5_000_000], [5_100_001, 8_000_000], [8_000_001, 9_000_001]]


def test_replay_restart_rebases_only_uncommitted_events_and_preserves_mapping(tmp_path):
    class Preview:
        def __init__(self): self.frames = []
        def offer(self, camera, stamp, payload): self.frames.append(stamp)
        def end_source(self): pass

    (tmp_path / "frame.jpg").write_bytes(b"original")
    events = [SensorEvent(t, "raw", "/camera/CAM_FRONT", filename="frame.jpg")
              for t in (1_000_000, 2_000_000, 3_000_000)]
    for epoch in (100_000_000, 130_000_000):
        with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
            raw = RawStore(store, tmp_path / "raw")
            recorder, preview = RawRecorder(raw), Preview()
            player = SceneReplay(events, Collector(store), recorder, source_id="scene", dataroot=tmp_path,
                                 epoch_us=epoch, monotonic_us=0, live_edge=preview)
            assert player.tick(epoch // 1000, 0) == 1
            assert preview.frames == [epoch]
            recorder.close()
            if epoch == 130_000_000:
                assert player.state["time_segments"] == [dict(from_index=0, epoch_us=100_000_000), dict(from_index=1, epoch_us=129_000_000)]
                assert [r[0] for r in store.db.execute("SELECT t_start_us FROM raw_files ORDER BY t_start_us")] == [100_000_000, 130_000_000]


def test_camera_request_versions_reject_delayed_mutations_across_restart(tmp_path):
    path = tmp_path / "sessions.sqlite"
    sessions = LiveSessions(path, clock_ms=lambda: 1000)
    sid = sessions.start("v1")["id"]
    sessions.change(sid, camera="CAM_FRONT", mutation_version=2)
    sessions.close()
    sessions = LiveSessions(path, clock_ms=lambda: 1000)
    assert sessions.change(sid, camera="CAM_BACK", mutation_version=1)["camera"] == "CAM_FRONT"
    assert sessions.change(sid, camera="CAM_BACK", mutation_version=2)["camera"] == "CAM_FRONT"
    assert sessions.change(sid, camera="CAM_BACK", mutation_version=3)["camera"] == "CAM_BACK"
    sessions.close()


def test_analysis_does_not_fill_replay_downtime(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 40_000_000)
        recorder = RawRecorder(raw, scene_id="scene")
        for stamp in (1_000_000, 31_000_000):
            recorder.append(stamp, "/camera/CAM_FRONT", b"original")
            recorder.close()
        exports = RawExports(raw)
        exports.request(save("analysis", 1_000_000, 31_000_001))
        assert exports.step()
        assert exports.status("analysis")["missing"] == [[1_000_001, 31_000_000]]


def test_closed_legacy_recording_gets_camera_index_without_changing_bytes(tmp_path):
    path = tmp_path / "edge.sqlite"
    with TelemetryStore(path, "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        for stamp in (100, 200, 300):
            recorder.append(stamp, "/camera/CAM_FRONT", b"original")
        recorder.close()
        fid, wire = store.db.execute("SELECT id,metadata FROM raw_files").fetchone()
        original = raw._path(fid).read_bytes()
        meta = json.loads(wire)
        del meta["camera_ranges"]
        with store.atomic():
            store.db.execute("UPDATE raw_files SET metadata=? WHERE id=?", (json.dumps(meta), fid))
    with TelemetryStore(path, "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        assert raw._path(fid).read_bytes() == original
        exports = RawExports(raw)
        assert exports.request(save("legacy", mode="video"))["missing"] == []
        assert exports.step()
        assert exports.status("legacy")["coverage"] == [[100, 301]]


def test_legacy_prefixes_without_predecessor_evidence_do_not_invent_continuity():
    from fleetsentinel_ingest.clips.coverage import video_ranges
    snapshots = [dict(scene_id="scene", camera_ranges={"/camera/CAM_FRONT": [[t, t + 1]]}) for t in (100, 300)]
    assert video_ranges(snapshots, "CAM_FRONT", 100, 301) == [[100, 101], [300, 301]]
