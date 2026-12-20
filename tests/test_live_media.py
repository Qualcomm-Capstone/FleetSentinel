import io
import json

from PIL import Image

from fleetsentinel_ingest.collection_policy import Collector
from fleetsentinel_ingest.live_media import LatestFrames, read_stamp, stamp_preview
from fleetsentinel_ingest.live_sessions import LiveSessions
from fleetsentinel_ingest.telemetry_store import TelemetryStore


def test_display_timestamp_survives_preview_jpeg_and_rejects_corruption():
    image = stamp_preview(Image.new("RGB", (1600, 900), "blue"), 1_794_234_567_891_234)
    buf = io.BytesIO()
    image.save(buf, "JPEG", quality=50)
    assert read_stamp(Image.open(io.BytesIO(buf.getvalue()))) == 1_794_234_567_891_234
    image.paste((200, 200, 200), (12, 0, 18, 16))
    assert read_stamp(image) is None


def test_preview_mailbox_is_bounded_and_does_not_drain_old_frames():
    frames = LatestFrames()
    for i in range(10000):
        frames.offer("CAM_FRONT", i, b"original")
    assert len(frames.frames) == 1
    assert frames.latest("CAM_FRONT", 0) == (9999, b"original")
    assert frames.latest("CAM_FRONT", 9999) is None


def test_stale_downlink_cannot_revive_stopped_live_stream(tmp_path):
    clock = [1_000_000]
    sessions = LiveSessions(tmp_path / "control.sqlite", clock_ms=lambda: clock[0])
    class Edge:
        def status(self):
            return {"cameras": {}}
    with TelemetryStore(tmp_path / "edge.sqlite", "car-1") as store:
        collector = Collector(store, clock=lambda: clock[0], live_edge=Edge())
        view = sessions.start("car-1")
        start = sessions.command("car-1")
        assert collector.command(start)["status"] == "applied"
        sessions.stop(view["id"])
        stop = sessions.command("car-1")
        assert collector.command(stop)["status"] == "applied"
        assert collector.command(start)["status"] == "applied"  # original durable receipt
        assert json.loads(store.get_meta("live_desired"))["channels"] == []
        changed_id = start | {"command_id": "late-copy"}
        assert collector.command(changed_id)["status"] == "rejected"
        assert json.loads(store.get_meta("live_desired"))["version"] == stop["version"]
    sessions.close()


def test_media_capabilities_cannot_publish_as_reader_or_cross_camera(tmp_path):
    sessions = LiveSessions(tmp_path / "control.sqlite")
    a = sessions.start("car-1")
    b = sessions.start("car-1", "CAM_BACK")
    command = sessions.command("car-1")
    front = next(c for c in command["channels"] if c["camera"] == "CAM_FRONT")
    assert sessions.authorize_media("read", a["stream"], a["id"])
    assert not sessions.authorize_media("read", b["stream"], a["id"])
    assert not sessions.authorize_media("publish", a["stream"], a["id"])
    assert sessions.authorize_media("publish", a["stream"], front["publish_token"])
    sessions.stop(a["id"])
    assert not sessions.authorize_media("read", a["stream"], a["id"])
    assert not sessions.authorize_media("publish", a["stream"], front["publish_token"])
    sessions.close()


def test_congested_camera_reduces_all_requested_encoders_without_removing_a_screen():
    from fleetsentinel_ingest.live_media import LiveEdge
    from fleetsentinel_ingest.live_codec import LiveH264Encoder
    edge = LiveEdge(None, "http://localhost:8889")
    front, back = LiveH264Encoder(), LiveH264Encoder()
    edge.publishers = {"CAM_FRONT": front, "CAM_BACK": back}
    edge.rate_proposals = {"CAM_FRONT": 250_000, "CAM_BACK": 1_000_000}
    edge._share_rates()
    assert front.target_bitrate == back.target_bitrate == 250_000
    assert len(edge.publishers) == 2
    edge.rate_proposals["CAM_FRONT"] = 400_000
    edge._share_rates()
    assert front.target_bitrate == back.target_bitrate == 400_000


def test_simulator_preview_uses_arrival_freshness_without_rewriting_archive_time():
    from fleetsentinel_ingest.live_media import LiveEdge
    now = [10.0]
    edge = LiveEdge(None, "http://localhost:8889", source_clock="simulation")
    edge.mailbox = LatestFrames(clock=lambda: now[0])
    edge.offer("CAM_FRONT", 1234, b"original")
    assert not edge.frame_is_stale("CAM_FRONT", 1234)
    assert edge.mailbox.latest("CAM_FRONT", 0) == (1234, b"original")
    now[0] += 1.01
    assert edge.frame_is_stale("CAM_FRONT", 1234)
    edge.offer("CAM_FRONT", 2345, b"new")
    assert edge.frame_is_stale("CAM_FRONT", 1234)
    assert not edge.frame_is_stale("CAM_FRONT", 2345)
    wall = LiveEdge(None, "http://localhost:8889")
    wall.offer("CAM_FRONT", 1234, b"old")
    assert wall.frame_is_stale("CAM_FRONT", 1234)


def test_relay_reclaims_retired_peer_rate_without_exceeding_budget():
    from types import SimpleNamespace
    from fleetsentinel_ingest.live_media import LiveEdge

    live = LiveEdge(None, "http://localhost")
    live.uplink_bps = 450_000
    peer, relay = ("CAM_FRONT", "peer"), ("CAM_FRONT", None)
    live.publishers = {key: SimpleNamespace(target_bitrate=180_000) for key in (peer, relay)}
    live.rate_proposals = {key: 180_000 for key in (peer, relay)}
    live._retire_publisher(peer)
    assert live.rate_proposals == {relay: 360_000}
    assert live.publishers[relay].target_bitrate == 360_000
