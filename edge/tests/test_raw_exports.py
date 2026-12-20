import json

import pytest

from mcap.reader import make_reader

from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.message_factory import GetMessageClass

from fleetsentinel_ingest.clips.exports import RawExports
from fleetsentinel_ingest.clips.recorder import RawRecorder
from fleetsentinel_ingest.clips.store import RawStore
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.collection_policy import Collector, Policy


def messages(files):
    result = []
    for file in files:
        with file["path"].open("rb") as stream:
            result += [(m.log_time // 1000, c.topic, m.data) for _, c, m in make_reader(stream).iter_messages()]
    return sorted(result)


def request(request_id="save-1", mode="video"):
    return dict(command_id=request_id, mode=mode, camera="CAM_FRONT", start_us=100, end_us=301)


def test_export_uses_recorded_interval_even_when_source_runs_ahead_of_wall_time(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 125)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"first")
        recorder.append(300, "/camera/CAM_FRONT", b"last")
        recorder.close()
        exports = RawExports(raw, capture_end_us=lambda: 301)
        with pytest.raises(ValueError, match="already captured"):
            exports.request(dict(request(), end_us=302))
        assert exports.request(request())["state"] == "QUEUED"
        assert raw.clock_us() == 125


def test_video_export_uses_fsynced_open_prefix_and_preserves_exact_bytes(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw, calibration={"CAM_FRONT": {"x": 1}, "LIDAR_TOP": {"x": 2}})
        recorder.append(100, "/camera/CAM_FRONT", b"original-jpeg-1")
        recorder.append(200, "/lidar/LIDAR_TOP", b"points")
        recorder.append(300, "/camera/CAM_FRONT", b"original-jpeg-2")
        exports = RawExports(raw)
        assert exports.request(request())["state"] == "QUEUED"
        assert not raw.pending_files()  # Input pin is not an upload selection.
        recorder.append(400, "/camera/CAM_FRONT", b"later-frame")
        assert exports.step()
        assert exports.status("save-1")["state"] == "READY"
        files = raw.pending_files()
        assert messages(files) == [(100, "/camera/CAM_FRONT", b"original-jpeg-1"),
                                   (300, "/camera/CAM_FRONT", b"original-jpeg-2")]
        assert files[0]["calibration"] == {"CAM_FRONT": {"x": 1}}
        assert not store.db.execute("SELECT * FROM raw_export_inputs").fetchall()
        assert exports.status("save-1")["uploaded_file_ids"] == []
        recorder.close()


def test_upgrade_reads_only_the_original_recording_prefix_without_a_write_lock(tmp_path, monkeypatch):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"first")
        RawExports(raw).request(request())
        recorder.append(200, "/camera/CAM_FRONT", b"later")
        recorder.close()

        with store.atomic():
            store.db.execute("UPDATE raw_export_inputs SET metadata = json_remove(metadata, '$.camera_ranges')")

        original_open = raw.open_snapshot
        opened = []

        def open_snapshot(file_id):
            assert not store.db.in_transaction
            opened.append(file_id)
            return original_open(file_id)

        monkeypatch.setattr(raw, "open_snapshot", open_snapshot)
        exports = RawExports(raw)
        assert exports.status("save-1")["coverage"] == [[100, 101]]

        RawExports(raw)
        assert len(opened) == 1
        assert exports.step()
        assert messages(raw.pending_files()) == [(100, "/camera/CAM_FRONT", b"first")]


@pytest.mark.parametrize("state", ["READY", "FAILED"])
def test_export_without_an_output_receipt_keeps_drain_pending(tmp_path, state):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        exports = RawExports(raw)
        exports.request(request())
        with store.atomic():
            store.db.execute("UPDATE raw_exports SET state = ?", (state,))

        assert exports.pending()


def test_export_input_pin_survives_retention_and_derived_file_is_not_reselected(tmp_path):
    clock = [1000]
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", retention_us=10, clock_us=lambda: clock[0])
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        exports = RawExports(raw)
        exports.request(request(mode="analysis"), context={"perception_source": "dataset_annotations"})
        assert raw.diagnostics()["pinned_files"] == 1
        assert raw.diagnostics()["pinned_bytes"] == raw.used_bytes()
        clock[0] += 100
        raw.prune()
        assert raw.diagnostics()["file_states"].get("DELETED", 0) == 0
        assert exports.step()
        assert exports.status("save-1")["state"] == "READY"
        original = raw.request_clip("incident", 100, 301)["file_ids"]
        output = exports.status("save-1")["file_ids"]
        assert set(original).isdisjoint(output)
        with raw._path(output[0]).open("rb") as stream:
            meta = [m for m in make_reader(stream).iter_metadata() if m.name == "fleetsentinel.export"]
            assert json.loads(meta[0].metadata["manifest"])["context"]["perception_source"] == "dataset_annotations"


def test_live_defers_packaging_without_releasing_input_and_duplicate_request_is_idempotent(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        exports = RawExports(raw)
        exports.request(request())
        exports.request(request())
        assert store.db.execute("SELECT COUNT(*) FROM raw_exports").fetchone()[0] == 1
        with store.atomic():
            store.set_meta("live_desired", json.dumps({"channels": [{"camera": "CAM_FRONT"}], "expires_at_ms": 10}))
        assert not exports.step()
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_inputs").fetchone()[0] == 1
        with store.atomic():
            store.set_meta("live_desired", "{}")
        assert exports.step()
        assert len(raw.pending_files()) == 1


def test_packaging_restart_cannot_publish_abandoned_output(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        exports = RawExports(raw)
        exports.request(request())
        with store.atomic():
            store.db.execute("UPDATE raw_exports SET state='PACKAGING'")
        assert not raw.pending_files()
        assert RawExports(raw).step()
        assert messages(raw.pending_files()) == [(100, "/camera/CAM_FRONT", b"original")]


def test_server_completion_survives_local_retention_expiry(tmp_path):
    clock = [1000]
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", retention_us=10, clock_us=lambda: clock[0])
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        exports = RawExports(raw)
        exports.request(request())
        exports.step()
        fid = exports.status("save-1")["file_ids"][0]
        with store.atomic():
            store.db.execute("UPDATE raw_files SET job_id='job-1' WHERE id=?", (fid,))
        raw.complete_file(fid, dict(id="job-1", state="COMPLETED", blob_uri="s3://fleet-raw/object.mcap"))
        assert exports.status("save-1")["state"] == "COMPLETED"
        clock[0] += 100
        raw.prune()
        assert not raw._path(fid).exists()
        status = exports.status("save-1")
        assert status["state"] == "COMPLETED"
        assert status["objects"][0]["blob_uri"] == "s3://fleet-raw/object.mcap"
        assert not exports.pending()


def test_analysis_exports_context_as_self_describing_protobuf(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        collector = Collector(store, Policy(channels=("*",)), raw_store=raw)
        common = dict(scene_id="scene", channel="ego_pose", values_num={}, values_vec={}, values_str={})
        for stamp in (99, 100, 300, 301):
            log_time = 101 if stamp == 100 else stamp
            collector.observe(dict(common, sensor_time=stamp, log_time=log_time), now_ms=1)
        exports = RawExports(raw)
        exports.request(request(mode="analysis"))
        assert exports.step()
        assert exports.status("save-1")["state"] == "READY"

        decoded = []
        for file in raw.pending_files():
            with file["path"].open("rb") as stream:
                for schema, channel, message in make_reader(stream).iter_messages():
                    if channel.topic != "/context/signal":
                        continue
                    assert channel.message_encoding == schema.encoding == "protobuf"
                    pool = DescriptorPool()
                    for descriptor in FileDescriptorSet.FromString(schema.data).file:
                        pool.Add(descriptor)
                    message_type = GetMessageClass(pool.FindMessageTypeByName(schema.name))
                    row = message_type.FromString(message.data)
                    decoded.append((message.log_time // 1000, row.sensor_time, row.log_time, row.channel))
        assert decoded == [(100, 100, 101, "ego_pose"), (300, 300, 300, "ego_pose")]


def test_analysis_source_and_request_time_context_are_explicit(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"original")
        recorder.close()
        collector = Collector(store, raw_store=raw, clock=lambda: 1)
        collector.raw_exports = RawExports(raw, source_context={"source": "synthetic_test", "perception_source": "unavailable"})
        result = collector.command(request(mode="analysis") | dict(type="raw_export_request", vehicle_id="v1", expires_at_ms=100))
        assert result["status"] == "applied"
        context = json.loads(store.db.execute("SELECT context FROM raw_exports").fetchone()[0])
        assert context["source"] == "synthetic_test"
        assert context["perception_source"] == "unavailable"
        assert context["snapshot_time_us"] == 1000 and context["snapshot_scope"] == "request_time"
        assert context["incident_episodes"] == []
        assert "diagnostics_at_capture_time" in context["unavailable"]


def test_recording_rotation_gaps_are_not_loss_but_deleted_file_intervals_are(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw, scene_id="scene")
        for stamp in (100, 200, 300):
            recorder.append(stamp, "/camera/CAM_FRONT", b"sample")
            recorder.close()
        exports = RawExports(raw)
        assert exports.request(request())["missing"] == []
        exports.step()
        assert exports.status("save-1")["missing"] == []
        assert len(messages(raw.pending_files())) == 3
        # Model a file already removed by retention before a later request.
        middle = store.db.execute("SELECT id FROM raw_files WHERE t_start_us=200 AND json_extract(metadata,'$.export_request') IS NULL").fetchone()[0]
        with store.atomic():
            store.db.execute("UPDATE raw_files SET state='DELETING' WHERE id=?", (middle,))
        raw._finish_delete(middle)
        assert exports.request(request(request_id="save-2"))["missing"] == [[101, 300]]
        exports.step()
        assert exports.status("save-2")["missing"] == [[101, 300]]


def test_export_footer_failure_keeps_inputs_and_does_not_kill_other_exports(tmp_path, monkeypatch):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        recorder = RawRecorder(raw)
        recorder.append(100, "/camera/CAM_FRONT", b"protected-original")
        recorder.close()
        exports = RawExports(raw)
        exports.request(request("save-1"))
        exports.request(request("save-2"))
        close = RawRecorder.close
        failed_recorders = []
        def fail_footer(target):
            if target._metadata().get("export_request") == "save-1":
                failed_recorders.append(target)
                raise OSError("simulated footer write failure")
            return close(target)
        monkeypatch.setattr(RawRecorder, "close", fail_footer)
        assert exports.step()
        assert exports.status("save-1")["state"] == "FAILED"
        assert "footer write failure" in exports.status("save-1")["error"]
        assert failed_recorders and all(r._fp is None for r in failed_recorders)
        assert store.db.execute("SELECT COUNT(*) FROM raw_export_inputs WHERE request_id='save-1'").fetchone()[0] == 1
        assert not raw.pending_files(), "failed output must not be uploaded"
        assert exports.step(), "the next accepted export must still run"
        assert exports.status("save-2")["state"] == "READY"
        assert messages(raw.pending_files()) == [(100, "/camera/CAM_FRONT", b"protected-original")]
        # Retry reuses the protected request snapshot even after ordinary
        # recording adds new frames inside the requested time interval.
        monkeypatch.setattr(RawRecorder, "close", close)
        recorder.append(200, "/camera/CAM_FRONT", b"not-in-original-snapshot")
        recorder.close()
        assert exports.retry("save-1")["state"] == "QUEUED"
        assert exports.retry("save-1")["state"] == "QUEUED"
        assert exports.step()
        assert exports.status("save-1")["state"] == "READY"
        output = [f for f in raw.pending_files() if f["id"] in exports.status("save-1")["file_ids"]]
        assert messages(output) == [(100, "/camera/CAM_FRONT", b"protected-original")]
        assert exports.retry("save-1")["state"] == "READY"
        assert not exports.step()


def test_retry_command_is_durable_and_duplicate_does_not_start_a_second_attempt(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        raw = RawStore(store, tmp_path / "raw", clock_us=lambda: 1000)
        exports = RawExports(raw)
        collector = Collector(store, raw_store=raw, clock=lambda: 1)
        collector.raw_exports = exports
        exports.request(request())
        assert exports.step() and exports.status("save-1")["state"] == "FAILED"
        command = dict(type="raw_export_retry", command_id="retry-1", request_id="save-1", vehicle_id="v1", expires_at_ms=100)
        response = collector.command(command)
        assert response["status"] == "applied" and response["export"]["state"] == "QUEUED"
        assert exports.step() and exports.status("save-1")["state"] == "FAILED"
        assert collector.command(command) == response
        assert exports.status("save-1")["state"] == "FAILED"


def test_rerun_replays_each_complete_perception_frame(tmp_path, monkeypatch):
    import sys

    from mcap.writer import Writer
    from fleetsentinel_ingest.proto.ingest_pb2 import PerceptionObject
    from simulation.scripts import replay_rerun

    path = tmp_path / "objects.mcap"
    with path.open("wb") as stream:
        writer = Writer(stream)
        writer.start()
        context = writer.register_channel("/context/perception", "protobuf", 0)
        legacy = writer.register_channel("/perception/objects", "json", 0)
        for stamp, track in ((10, "first"), (10, "second"), (20, "third")):
            row = PerceptionObject(track_id=track)
            writer.add_message(context, stamp, row.SerializeToString(), stamp)
        payload = json.dumps({"objects": [{"track_id": "legacy"}]}).encode()
        writer.add_message(legacy, 30, payload, 30)
        writer.finish()

    frames = []
    clock = []
    monkeypatch.setattr(replay_rerun.rr, "init", lambda *a, **kw: None)
    monkeypatch.setattr(replay_rerun.rr, "log", lambda *a, **kw: None)
    monkeypatch.setattr(replay_rerun.rr, "set_time", lambda _, timestamp: clock.append(round(timestamp * 1e9)))
    monkeypatch.setattr(replay_rerun, "log_objects",
                        lambda rows: frames.append((clock[-1], [row["track_id"] for row in rows])))
    monkeypatch.setattr(sys, "argv", ["replay_rerun.py", str(path)])
    assert replay_rerun.main() == 0
    assert frames == [(10, ["first", "second"]), (20, ["third"]), (30, ["legacy"])]
