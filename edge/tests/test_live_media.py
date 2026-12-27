import asyncio
import io
import json

import pytest
from PIL import Image

from fleetsentinel_ingest.collection_policy import Collector
from fleetsentinel_ingest.live.codec import PreviewTrack
from fleetsentinel_ingest.live.contract import validate_live_command
from fleetsentinel_ingest.live.media import LatestFrames, LiveEdge, read_stamp, stamp_preview
from fleetsentinel_ingest.live.signaling import signaling_origin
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


@pytest.fixture
def live_command():
    return dict(
        type="live_sync", command_id="start", vehicle_id="car-1", version=1,
        expires_at_ms=1_030_000, uplink_bps=6_000_000, stream_bps=2_000_000,
        channels=[dict(camera="CAM_FRONT", stream="live/car-1/CAM_FRONT/" + "a" * 32,
                       viewers=2, publish_token="b" * 48, media=True, peers=["c" * 48])],
    )


def test_live_command_cannot_reuse_another_vehicles_stream(live_command):
    validate_live_command(live_command)
    with pytest.raises(ValueError, match="identity"):
        validate_live_command(live_command | {"vehicle_id": "car-2"})


def test_remote_signaling_requires_https():
    with pytest.raises(ValueError, match="HTTPS"):
        signaling_origin("http://remote.invalid")
    assert signaling_origin("https://signal.test/") == "https://signal.test"


def test_stale_downlink_cannot_revive_stopped_live_stream_after_restart(tmp_path, live_command):
    class Edge:
        def status(self):
            return {"cameras": {}}

    stop = live_command | dict(command_id="stop", version=2, channels=[])
    with TelemetryStore(tmp_path / "edge.sqlite", "car-1") as store:
        collector = Collector(store, clock=lambda: 1_000_000, live_edge=Edge())
        assert collector.command(live_command)["status"] == "applied"
        assert collector.command(stop)["status"] == "applied"
    with TelemetryStore(tmp_path / "edge.sqlite", "car-1") as store:
        collector = Collector(store, clock=lambda: 1_000_001, live_edge=Edge())
        assert collector.command(live_command)["status"] == "applied"  # original durable receipt
        assert json.loads(store.get_meta("live_desired"))["channels"] == []
        changed_id = live_command | {"command_id": "late-copy"}
        assert collector.command(changed_id)["status"] == "rejected"
        assert json.loads(store.get_meta("live_desired"))["version"] == stop["version"]


def test_whip_cameras_share_the_vehicle_to_relay_limit():
    edge = LiveEdge(None, "http://localhost:8889")
    front = PreviewTrack(edge, "CAM_FRONT", 2_000_000)
    back = PreviewTrack(edge, "CAM_BACK", 2_000_000)
    edge.publishers = {("CAM_FRONT", None): front, ("CAM_BACK", None): back}
    edge.rate_proposals = {("CAM_FRONT", None): 250_000, ("CAM_BACK", None): 1_000_000}
    edge._share_rates()
    assert front.target_bitrate == back.target_bitrate == 250_000
    assert len(edge.publishers) == 2
    assert front.layer is not back.layer
    edge.rate_proposals["CAM_FRONT", None] = 400_000
    edge._share_rates()
    assert front.target_bitrate == back.target_bitrate == 400_000


def test_simulator_preview_uses_arrival_freshness_without_rewriting_archive_time():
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
    live = LiveEdge(None, "http://localhost")
    live.uplink_bps = 450_000
    peer, relay = ("CAM_FRONT", "peer"), ("CAM_FRONT", None)
    live.publishers = {key: PreviewTrack(live, key[0], 180_000) for key in (peer, relay)}
    live.rate_proposals = {key: 180_000 for key in (peer, relay)}
    live._retire_publisher(peer)
    assert live.rate_proposals == {relay: 360_000}
    assert live.publishers[relay].target_bitrate == 360_000


def test_shared_probe_and_alert_require_two_peers_of_one_camera(monkeypatch):
    from types import SimpleNamespace
    from fleetsentinel_ingest.live.rate import PeerPressure, UplinkRate
    from fleetsentinel_ingest.live.contract import peer_tag

    sent = []
    edge = LiveEdge(SimpleNamespace(vehicle_id="vehicle-1"), "http://localhost",
                    publish=lambda topic, payload: sent.append((topic, json.loads(payload))))
    now = [3]
    monkeypatch.setattr("fleetsentinel_ingest.live.media.time.monotonic", lambda: now[0])
    channel = dict(camera="CAM_FRONT", stream="front", peers=["one", "two"], media=False)
    desired = dict(command_id="cmd")
    for peer in channel["peers"]:
        history = edge.pressure[peer] = PeerPressure()
        rate = UplinkRate(0)
        target = 1_000_000
        for t in (1, 2, 3):
            previous = target
            target = rate.update(t, previous, 2_000_000, report=t, loss=.2)
            history.observe(t, rate, previous, target, 2_000_000)
        key = ("CAM_FRONT", peer)
        edge.publishers[key] = PreviewTrack(edge, key[0], 2_000_000)
        edge.rate_proposals[key] = target

    edge._notify_congestion(desired, [channel | {"peers": [p]} for p in channel["peers"]])
    assert set(edge.rate_proposals.values()) == {125_000}
    edge._notify_congestion(desired, [channel])
    assert set(edge.rate_proposals.values()) == {1_000_000}
    now[0] = 4
    for peer in channel["peers"]:
        assert not sent
        rate = UplinkRate(3)
        target = rate.update(4, 1_000_000, 2_000_000, report=4, loss=.2)
        edge.pressure[peer].observe(4, rate, 1_000_000, target, 2_000_000)
        edge._notify_congestion(desired, [channel])
    edge._notify_congestion(desired, [channel])
    tags = sorted(map(peer_tag, channel["peers"]))
    assert sent == [("fleet/v1/vehicle-1/live/congestion",
                     dict(command_id="cmd", stream="front", severity="severe", congested_peers=tags))]
    assert set(edge.rate_proposals.values()) == {125_000}
    assert sorted(edge.status()["congested_peers"]) == tags


def test_only_slow_viewers_share_the_second_layer_and_rejoin_on_recovery():
    edge = LiveEdge(None, "http://localhost")
    keys = [("CAM_FRONT", peer) for peer in ("a", "b", "c")]
    for key in keys:
        edge.publishers[key] = PreviewTrack(edge, key[0], 2_000_000)
        edge.rate_proposals[key] = 1_600_000
    edge._share_rates()
    a, b, c = edge.publishers.values()
    high = a.layer
    assert high is b.layer is c.layer and len(edge.layers) == 1
    edge.rate_proposals[keys[1]] = 400_000
    edge.rate_proposals[keys[2]] = 650_000
    edge._share_rates()
    assert b.layer is c.layer and b.layer.low and b.layer is not high
    assert b.target_bitrate == c.target_bitrate == 400_000
    assert a.layer is high and a.target_bitrate == 1_600_000
    edge.rate_proposals[keys[1]] = 880_000
    edge._share_rates()
    assert b.layer is c.layer and b.target_bitrate == 500_000
    edge.rate_proposals[keys[1]] = 1_600_000
    edge._share_rates()
    assert b.layer is high and len(edge.layers) == 2
    edge._retire_publisher(keys[2])
    assert list(edge.layers.values()) == [high]
    edge._retire_publisher(keys[1])
    edge._retire_publisher(keys[0])
    assert not edge.layers


def test_same_packet_is_shared_and_a_late_viewer_resumes_on_a_keyframe():
    async def play():
        edge = LiveEdge(None, "http://localhost", source_clock="simulation")
        camera = "CAM_FRONT"
        for peer in ("a", "b"):
            edge.publishers[camera, peer] = PreviewTrack(edge, camera, 2_000_000)
            edge.rate_proposals[camera, peer] = 1_000_000
        edge._share_rates()
        a, b = edge.publishers.values()
        assert a.recovery is not b.recovery
        buf = io.BytesIO()
        Image.new("RGB", (960, 540), "orange").save(buf, "JPEG")
        edge.offer(camera, 100_000, buf.getvalue())
        left, right = await asyncio.gather(a.recv(), b.recv())
        assert left is right and left.is_keyframe and a.layer.encoder.encode_calls == 1
        for t in (150_000, 200_000):
            edge.offer(camera, t, buf.getvalue())
            await a.recv()
        delayed = asyncio.create_task(b.recv())
        await asyncio.sleep(.015)
        assert not delayed.done()
        edge.offer(camera, 250_000, buf.getvalue())
        packet = await delayed
        assert packet.is_keyframe and packet is await a.recv()
        assert a.layer.encoder.encode_calls == 4
        edge.rate_proposals[camera, "b"] = 480_000
        edge._share_rates()
        edge.offer(camera, 300_000, buf.getvalue())
        one, two = await asyncio.gather(a.recv(), b.recv())
        assert one is not two and two.is_keyframe and one.pts == two.pts
        assert a.layer.encoder.encode_calls == 5 and b.layer.encoder.encode_calls == 1

    async def run():
        await asyncio.wait_for(play(), 3)

    asyncio.run(run())


def test_receiver_estimate_requires_congestion_and_does_not_affect_other_camera(monkeypatch):
    from fleetsentinel_ingest.live.codec import PeerPacketizer

    now = [10.0]
    monkeypatch.setattr("fleetsentinel_ingest.live.media.time.monotonic", lambda: now[0])
    edge = LiveEdge(None, "http://localhost")
    for key in (("CAM_FRONT", "a"), ("CAM_FRONT", "b"), ("CAM_BACK", "c")):
        edge.publishers[key] = PreviewTrack(edge, key[0], 2_000_000)
        edge.rate_proposals[key] = 1_600_000
    a, b, c = edge.publishers.values()
    PeerPacketizer(b).target_bitrate = 300_000
    edge._share_rates()
    assert a.layer is b.layer and not b.layer.low
    b.last_congestion = now[0]
    edge._share_rates()
    assert b.target_bitrate == 300_000 and b.layer.low
    assert a.target_bitrate == c.target_bitrate == 1_600_000
    assert a.layer is not c.layer
    now[0] += 3
    edge._share_rates()
    assert b.layer is a.layer and not b.layer.low


def test_relative_drop_selects_low_layer_without_flapping_at_the_boundary():
    edge = LiveEdge(None, "http://localhost")
    for peer in ("a", "b"):
        key = ("CAM_FRONT", peer)
        edge.publishers[key] = PreviewTrack(edge, "CAM_FRONT", 2_000_000)
        edge.rate_proposals[key] = 2_000_000
    edge._share_rates()
    a, b = edge.publishers.values()
    b.last_congestion = 1
    for rate, low in [(1_400_000, True), (1_550_000, True), (1_750_000, False)]:
        edge.rate_proposals["CAM_FRONT", "b"] = rate
        edge._share_rates()
        assert b.layer.low is low and not a.layer.low
        if low:
            assert a.target_bitrate == 2_000_000


def test_disconnect_during_encode_keeps_the_shared_job_for_the_other_viewer():
    async def play():
        camera = "CAM_FRONT"
        edge = LiveEdge(None, "http://localhost", source_clock="simulation")
        for peer in ("a", "b"):
            edge.publishers[camera, peer] = PreviewTrack(edge, camera, 2_000_000)
            edge.rate_proposals[camera, peer] = 1_000_000
        edge._share_rates()
        a, b = edge.publishers.values()
        started, resume = asyncio.Event(), asyncio.Event()
        encode = edge._encode_camera

        async def pause(*args):
            started.set()
            await resume.wait()
            await encode(*args)

        edge._encode_camera = pause
        buf = io.BytesIO()
        Image.new("RGB", (960, 540), "orange").save(buf, "JPEG")
        edge.offer(camera, 100_000, buf.getvalue())
        first = asyncio.create_task(a.recv())
        second = asyncio.create_task(b.recv())
        await started.wait()
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        edge._retire_publisher((camera, "a"))
        resume.set()
        assert (await second).is_keyframe
        assert b.layer.encoder.encode_calls == 1 and not edge.encoding

    async def run():
        await asyncio.wait_for(play(), 3)

    asyncio.run(run())


def test_completed_encode_is_removed_before_the_next_receiver_runs():
    async def run():
        camera = "CAM_FRONT"
        edge = LiveEdge(None, "http://localhost")
        loop = asyncio.get_running_loop()
        observed = loop.create_future()

        async def encode(*args):
            # Simulate a waiting receiver scheduled before any done callback.
            def inspect():
                observed.set_result(camera in edge.encoding)
            loop.call_soon(inspect)

        edge._encode_camera = encode
        task = asyncio.create_task(edge._produce(camera, 10, b"frame"))
        edge.encoding[camera] = task
        await task
        assert not await observed

    asyncio.run(run())
