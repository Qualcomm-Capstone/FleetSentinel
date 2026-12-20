"""Public service contract and per-vehicle lifecycle."""

import io
import json
import queue
import sqlite3
import sys
import time

import pytest

from fleetsentinel_ingest.agent.application import EdgeAgent
from fleetsentinel_ingest.agent.cli import main
from fleetsentinel_ingest.agent.config import AgentConfig, MqttSettings, RawSettings
from fleetsentinel_ingest.agent.service import read_status
from fleetsentinel_ingest.agent.settings import load_settings
from fleetsentinel_ingest.receivers.jsonl import JsonLines, MAX_LINE

BASE = '[agent]\nvehicle="v1"\ndatabase="data/edge.sqlite"\noffline=true\n'


def line(timestamp):
    return json.dumps(
        dict(
            scene_id="drive",
            channel="ego_pose",
            sensor_time=timestamp,
            log_time=timestamp,
            values_num={"speed_mps": 5},
            values_vec={},
            values_str={},
        )
    )


def test_validation_has_no_state_side_effects_and_checks_service_input(tmp_path):
    config = tmp_path / "vehicle.toml"
    config.write_text(BASE)
    assert main(["validate", "--config", str(config)]) == 0
    assert main(["validate", "--service", "--config", str(config)]) == 1
    config.write_text(BASE + 'fifo="run/signals"\n')
    settings = load_settings(config, service=True)
    assert settings.config.database == tmp_path / "data/edge.sqlite"
    assert settings.fifo == tmp_path / "run/signals"
    assert list(tmp_path.iterdir()) == [config]


@pytest.mark.parametrize(
    "text",
    [
        BASE.replace("offline=true", ""),
        BASE + "retention_ms=true",
        BASE + 'fifo="data/edge.sqlite-wal"',
        BASE + '[mqtt]\nhost="localhost"',
        BASE + "[policy]\nnormal_ms=5",
        BASE + "[policy]\nnromal_ms=500",
        BASE + '[raw]\nroot="raw"\nsources=["missing.mcap"]',
        BASE + '[live]\nmedia_url="https://localhost"',
    ],
)
def test_invalid_configuration_fails_before_startup(tmp_path, text):
    config = tmp_path / "agent.toml"
    config.write_text(text)
    with pytest.raises(ValueError):
        load_settings(config)
    assert not (tmp_path / "data").exists()


def test_repeated_run_recovers_database_and_keeps_accepted_rows(tmp_path, monkeypatch):
    config = tmp_path / "agent.toml"
    config.write_text(BASE)
    args = ["--config", str(config)]
    for n in (1, 2):
        monkeypatch.setattr(sys, "stdin", io.StringIO("bad\n" + line(n)))
        assert main(["run", *args]) == 0
        info = read_status(load_settings(config).status_path)
        assert info["rejected"] == 1 and info["unadmitted"] == 0
        assert info["state"] == "stopped" and main(["status", *args]) == 1
        with EdgeAgent.open(load_settings(config).config) as agent:
            assert agent.store.ring_count() == n
            assert agent.store.pending() + agent.store.scheduled() == n
            with pytest.raises(RuntimeError, match="owns this database"):
                with EdgeAgent.open(agent.config):
                    pytest.fail("duplicate writer")


def test_failed_start_rolls_back_in_reverse_and_releases_storage(tmp_path, monkeypatch):
    events = []
    closed = []

    class Transport:
        def __init__(self, *args):
            pass

        def start(self):
            events.append("start")

        def publish(self, *args):
            pass

        def close(self):
            events.append("close")

    class Capture:
        alive = False

        def __init__(self, store, raw, sources, **kwargs):
            self.store = store

        def start(self):
            closed.append(self.store)
            raise RuntimeError("capture unavailable")

        def close(self):
            assert self.store.ring_count() == 0
            events.append("capture-close")

    monkeypatch.setattr("fleetsentinel_ingest.agent.application.Connection", Transport)
    monkeypatch.setattr("fleetsentinel_ingest.agent.application.RawReplayRuntime", Capture)
    cfg = AgentConfig(
        "v1",
        tmp_path / "agent.sqlite",
        mqtt=MqttSettings("localhost", 8883, tmp_path, tmp_path, tmp_path),
        raw=RawSettings(tmp_path / "raw", sources=(), upload=False),
    )
    with EdgeAgent.open(cfg, start=False) as agent:
        assert not events
        with pytest.raises(RuntimeError, match="not started"):
            agent.tick()
    events.clear()
    with pytest.raises(RuntimeError, match="capture unavailable"):
        with EdgeAgent.open(cfg):
            pytest.fail("partial startup")
    assert events == ["start", "capture-close", "close"]
    with pytest.raises(sqlite3.ProgrammingError):
        closed[0].ring_count()
    with EdgeAgent.open(AgentConfig("v1", cfg.database)):
        pass


def test_fifo_handles_fragmentation_reconnect_and_backpressure(tmp_path):
    fifo = tmp_path / "signals"
    samples = queue.Queue(maxsize=1)
    with JsonLines.open(fifo) as source:
        with fifo.open("w") as writer:
            writer.write(line(1)[:10])
            writer.flush()
            source.poll(samples)
            assert samples.empty()
            writer.write(line(1)[10:] + "\n" + line(2) + "\n")
        source.poll(samples)
        source.poll(samples)
        assert samples.get_nowait()["sensor_time"] == 1
        source.poll(samples)
        assert samples.get_nowait()["sensor_time"] == 2
        with fifo.open("w") as writer:
            writer.write(line(3) + "\n")
        source.poll(samples)
        assert samples.get_nowait()["sensor_time"] == 3
        assert not source.eof


def test_bad_rows_do_not_block_following_input():
    source = JsonLines(
        io.StringIO("x" * (MAX_LINE + 20) + "\n" + line(1).replace("5}", "NaN}") + "\n" + line(2))
    )
    samples = queue.Queue(maxsize=1)
    for _ in range(4):
        source.poll(samples)
    assert source.rejected == 2
    assert samples.get_nowait()["sensor_time"] == 2


def test_status_detects_unresponsive_owner(tmp_path):
    path = tmp_path / "status.json"
    path.write_text(json.dumps({"state": "running", "updated": time.time() - 60}))
    assert read_status(path)["state"] == "stale"


def test_failed_recorder_is_visible_to_process_supervisor(tmp_path):
    source = tmp_path / "damaged.mcap"
    source.write_bytes(b"not an MCAP")
    cfg = AgentConfig(
        "v1", tmp_path / "agent.sqlite", raw=RawSettings(tmp_path / "raw", sources=(source,), upload=False)
    )
    with EdgeAgent.open(cfg) as agent:
        agent.replay.wait(timeout=5)
        with pytest.raises(RuntimeError, match="worker stopped"):
            agent.tick()
        assert agent.store.get_meta("raw_replay_state") == "FAILED"


def test_recorded_camera_reaches_preview_with_the_same_timestamp(tmp_path):
    from mcap.writer import Writer
    from fleetsentinel_ingest.clips.camera import RawCameraFrame, ENCODING
    from fleetsentinel_ingest.receivers.mcap import RawReplayRuntime

    source = tmp_path / "drive.mcap"
    frame = RawCameraFrame(bytes(range(16)), 2, 2, 0)
    with source.open("wb") as stream:
        writer = Writer(stream)
        writer.start()
        channel = writer.register_channel("/camera/CAM_FRONT", ENCODING, 0)
        writer.add_message(channel, 1000, frame.pack(), 1000)
        writer.finish()

    class Preview:
        def offer(self, camera, timestamp, data):
            self.frame = camera, timestamp, data

        def end_source(self):
            replay.close()

    cfg = AgentConfig("v1", tmp_path / "agent.sqlite", raw=RawSettings(tmp_path / "raw", upload=False))
    with EdgeAgent.open(cfg) as agent:
        preview = Preview()
        replay = RawReplayRuntime(agent.store, agent.raw, (source,), live=preview)
        replay._work()
        camera, timestamp, received = preview.frame
        assert camera == "CAM_FRONT" and received == frame
        from mcap.reader import make_reader

        with next(agent.raw.root.rglob("*.mcap")).open("rb") as stored:
            _, _, message = next(make_reader(stored).iter_messages())
            assert message.log_time == timestamp * 1000 and message.data == frame.pack()


def test_fifo_has_one_reader_even_across_vehicle_databases(tmp_path):
    fifo = tmp_path / "signals"
    with JsonLines.open(fifo):
        with pytest.raises(RuntimeError, match="owns this input FIFO"):
            with JsonLines.open(fifo):
                pytest.fail("second reader could misattribute sensor data")
    with JsonLines.open(fifo) as reopened:
        assert not reopened.eof


def test_status_volume_failure_does_not_abort_collection(tmp_path, monkeypatch, caplog):
    from fleetsentinel_ingest.agent.service import StatusReporter

    def full(self, status):
        raise OSError("disk is full")

    monkeypatch.setattr(StatusReporter, "_replace", full)
    monkeypatch.setattr(sys, "stdin", io.StringIO(line(5)))
    config = tmp_path / "agent.toml"
    config.write_text(BASE)
    assert main(["run", "--config", str(config)]) == 0
    assert caplog.text.count("disk is full") == 1
    with EdgeAgent.open(load_settings(config).config) as agent:
        assert agent.store.ring_count() == 1


def test_overflowing_anomaly_does_not_block_valid_signal():
    invalid = {"signal": json.loads(line(2**63 - 1)), "anomaly": True}
    source = JsonLines(io.StringIO(json.dumps(invalid) + "\n" + line(1) + "\n"))
    samples = queue.Queue()
    source.poll(samples)
    assert source.rejected == 1
    assert samples.get_nowait()["sensor_time"] == 1


def test_worker_timeout_keeps_database_owned_until_worker_exits(tmp_path, monkeypatch):
    import threading
    from fleetsentinel_ingest.agent.worker import BackgroundWorker

    release = threading.Event()
    checked = threading.Event()

    class SlowRecorder(BackgroundWorker):
        def __init__(self, store, *args, **kwargs):
            super().__init__("slow-recorder", timeout=0.01)
            self.store = store

        def _work(self):
            release.wait(5)
            self.store.ring_count()
            checked.set()

    monkeypatch.setattr("fleetsentinel_ingest.agent.application.RawReplayRuntime", SlowRecorder)
    cfg = AgentConfig("v1", tmp_path / "db", raw=RawSettings(tmp_path / "raw", sources=()))
    try:
        with pytest.raises(TimeoutError, match="slow-recorder"):
            with EdgeAgent.open(cfg):
                pass
        with pytest.raises(RuntimeError, match="owns this database"):
            with EdgeAgent.open(cfg):
                pytest.fail("worker still owns the database")
    finally:
        release.set()
    assert checked.wait(2)
    deadline = time.monotonic() + 2
    while True:
        try:
            with EdgeAgent.open(AgentConfig("v1", cfg.database)):
                break
        except RuntimeError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


def test_failed_shutdown_is_reported_as_failure(tmp_path, monkeypatch):
    from fleetsentinel_ingest.receivers.mcap import RawReplayRuntime
    from fleetsentinel_ingest.agent import service

    def unavailable():
        pytest.fail("failed shutdown reporting must not access the database")

    original = RawReplayRuntime.close

    def fail_close(self):
        original(self)
        monkeypatch.setattr(self.store, "pending", unavailable)
        monkeypatch.setattr(self.store, "scheduled", unavailable)
        raise RuntimeError("shutdown error")

    monkeypatch.setattr(RawReplayRuntime, "close", fail_close)
    monkeypatch.setattr(service, "_process", lambda *args: None)
    config = tmp_path / "vehicle.toml"
    config.write_text(BASE + '[raw]\nroot="raw"')
    assert main(["run", "--config", str(config)]) == 1
    assert read_status(load_settings(config).status_path)["state"] == "failed"


def test_oversized_mcap_message_fails_instead_of_retrying_forever(tmp_path):
    from mcap.writer import Writer

    source = tmp_path / "oversized.mcap"
    with source.open("wb") as stream:
        writer = Writer(stream)
        writer.start()
        channel = writer.register_channel("/lidar", "binary", 0)
        writer.add_message(channel, 1000, bytes(8192), 1000)
        writer.finish()
    config = AgentConfig(
        "v1", tmp_path / "db", raw=RawSettings(tmp_path / "raw", max_bytes=8192, sources=(source,))
    )
    with EdgeAgent.open(config) as agent:
        agent.replay.wait(timeout=2)
        assert not agent.replay.alive
        assert agent.store.get_meta("raw_replay_state") == "FAILED"


@pytest.mark.parametrize(
    "fields",
    [
        dict(type="raw_export_request", mode="analysis", start_us=[], end_us=301),
        dict(
            type="live_sync",
            version=1,
            channels=[dict(camera="CAM_FRONT", stream=None, publish_token="a" * 48)],
        ),
    ],
)
def test_invalid_command_is_rejected_without_stopping_collection(tmp_path, fields):
    from fleetsentinel_ingest.clips.exports import RawExports

    cfg = AgentConfig("v1", tmp_path / "db", raw=RawSettings(tmp_path / "raw", upload=False))
    with EdgeAgent.open(cfg) as agent:
        agent.collector.raw_exports = RawExports(agent.raw)
        agent.collector.live_edge = object()
        command = dict(
            command_id="invalid", vehicle_id="v1", expires_at_ms=agent.collector.clock() + 1000, **fields
        )
        result = agent.collector.command(command)
        assert result["status"] == "rejected"
        assert agent.collector.command(command) == result
        agent.runtime.samples.put_nowait(json.loads(line(1)))
        agent.tick()
        assert agent.store.ring_count() == 1
