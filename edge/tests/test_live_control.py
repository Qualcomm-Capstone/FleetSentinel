import asyncio
import json

from aiohttp import web
import pytest

from fleetsentinel_ingest.control.live import LiveControl


class Connection:
    def __init__(self):
        self.sent = []

    def publish(self, topic, payload):
        self.sent.append((topic, json.loads(payload)))


class Request:
    def __init__(self, sid, body):
        self.match_info = {"sid": sid}
        self.body = body

    async def json(self):
        return self.body


@pytest.fixture
def control(tmp_path):
    service = LiveControl(tmp_path / "control.sqlite", Connection(), "http://127.0.0.1:8889")
    now = [1_000_000]
    service.sessions.clock = lambda: now[0]
    yield service, now
    service.commands.close()
    service.sessions.close()


def test_lost_save_reply_can_retry_after_camera_change_and_command_expiry(control):
    service, now = control
    viewer = service.sessions.start("v1")
    body = dict(request_id="save-1", mode="video", camera="CAM_FRONT", start_us=100, end_us=200)
    request = Request(viewer["id"], body)
    assert asyncio.run(service.request_export(request)).status == 202
    service.sessions.change(viewer["id"], camera="CAM_BACK")
    now[0] += 300_001
    assert asyncio.run(service.request_export(request)).status == 202
    assert service.commands.db.execute("SELECT COUNT(*) FROM commands").fetchone()[0] == 1
    assert not service.commands.pending(now[0])  # Retries cannot revive an expired command.
    other = service.sessions.start("v1")
    with pytest.raises(web.HTTPNotFound):
        asyncio.run(service.request_export(Request(other["id"], body)))
    with pytest.raises(ValueError, match="reused"):
        asyncio.run(service.request_export(Request(viewer["id"], body | {"end_us": 201})))


def test_new_save_cannot_request_an_unviewed_camera(control):
    service, _ = control
    viewer = service.sessions.start("v1")
    with pytest.raises(ValueError, match="viewed camera"):
        asyncio.run(service.request_export(Request(viewer["id"], dict(
            request_id="save-1", mode="video", camera="CAM_BACK", start_us=100, end_us=200))))
    assert not service.commands.pending(service.sessions.clock())


def test_export_receipt_does_not_erase_live_source_health(control):
    service, _ = control
    viewer = service.sessions.start("v1")
    service.sync("v1")
    command = service.connection.sent[-1][1]
    service.receive("fleet/v1/v1/reported", json.dumps(dict(
        vehicle_id="v1", command_id=command["command_id"], status="applied",
        live={"source_ended": True, "cameras": {}})))
    asyncio.run(service.request_export(Request(viewer["id"], dict(
        request_id="save-1", mode="video", start_us=100, end_us=200))))
    service.receive("fleet/v1/v1/reported", json.dumps(dict(
        vehicle_id="v1", command_id="save-1", status="applied", export={"state": "QUEUED"})))
    assert service.view(viewer["id"])["edge"]["source_ended"] is True
    assert json.loads(service.commands.db.execute("SELECT reported FROM commands WHERE id='save-1'").fetchone()[0])["export"]["state"] == "QUEUED"


def test_completed_archive_remains_queryable_after_vehicle_disconnect(control):
    service, _ = control
    viewer = service.sessions.start("v1")
    asyncio.run(service.request_export(Request(viewer["id"], dict(
        request_id="save-1", mode="video", start_us=100, end_us=200))))
    exported = dict(request_id="save-1", state="COMPLETED", objects=[{"blob_uri": "s3://fleet-raw/one"}])
    service.receive("fleet/v1/v1/reported", json.dumps(dict(
        vehicle_id="v1", command_id="save-1", status="applied", export=exported)))
    service.sessions.stop(viewer["id"])
    before = len(service.connection.sent)
    request = Request(viewer["id"], {})
    request.match_info["request_id"] = "save-1"
    response = asyncio.run(service.export_status(request))
    assert json.loads(response.body) == exported
    assert len(service.connection.sent) == before
    other = service.sessions.start("v1")
    request.match_info["sid"] = other["id"]
    with pytest.raises(web.HTTPNotFound):
        asyncio.run(service.export_status(request))


def test_pending_view_timeout_publishes_one_empty_desired_state(control):
    service, now = control
    viewer = service.sessions.start("v1")
    service.sync("v1")
    for _ in range(5):
        now[0] += 5000
        service.sessions.change(viewer["id"])
    now[0] += 5000
    service.refresh_views()
    assert service.sessions.get(viewer["id"])["ended"] == "START_TIMEOUT"
    assert service.connection.sent[-1][1]["channels"] == []
    total = service.commands.db.execute("SELECT COUNT(*) FROM commands").fetchone()[0]
    service.refresh_views()
    assert service.commands.db.execute("SELECT COUNT(*) FROM commands").fetchone()[0] == total


def test_late_frame_ack_for_previous_camera_does_not_cancel_new_start_deadline(control):
    service, _ = control
    old = service.sessions.start("v1")
    new = service.sessions.change(old["id"], camera="CAM_BACK")
    response = asyncio.run(service.change_view(Request(old["id"], dict(
        frame_received=True, frame_stream=old["stream"]))))
    assert json.loads(response.body)["first_frame_ms"] is None
    response = asyncio.run(service.change_view(Request(old["id"], dict(
        frame_received=True, frame_stream=new["stream"]))))
    assert json.loads(response.body)["first_frame_ms"] is not None


def test_retry_is_owner_scoped_idempotent_and_pending_command_hides_old_failure(control):
    service, now = control
    viewer = service.sessions.start("v1")
    asyncio.run(service.request_export(Request(viewer["id"], dict(
        request_id="save-1", mode="video", start_us=100, end_us=200))))
    retry = Request(viewer["id"], {"command_id": "retry-1"})
    retry.match_info["request_id"] = "save-1"
    assert asyncio.run(service.retry_export(retry)).status == 202
    assert asyncio.run(service.retry_export(retry)).status == 202
    assert service.commands.db.execute("SELECT COUNT(*) FROM commands WHERE id='retry-1'").fetchone()[0] == 1
    state = json.loads(asyncio.run(service.export_status(retry)).body)
    assert state["state"] == "REQUESTED"
    other = service.sessions.start("v1")
    thief = Request(other["id"], {"command_id": "retry-other"})
    thief.match_info["request_id"] = "save-1"
    with pytest.raises(web.HTTPNotFound):
        asyncio.run(service.retry_export(thief))
    now[0] += 300_001
    assert asyncio.run(service.retry_export(retry)).status == 202
    state = json.loads(asyncio.run(service.export_status(retry)).body)
    assert state["state"] == "FAILED" and "expired" in state["error"]
    assert not service.commands.pending(now[0])


def test_manual_re_request_preserves_original_owner_camera_and_interval_after_switch(control):
    service, _ = control
    viewer = service.sessions.start("v1")
    original = dict(request_id="save-1", mode="video", camera="CAM_FRONT", start_us=100, end_us=200)
    asyncio.run(service.request_export(Request(viewer["id"], original)))
    service.sessions.change(viewer["id"], camera="CAM_BACK")
    body = original | dict(request_id="manual-1", previous_request_id="save-1")
    assert asyncio.run(service.request_export(Request(viewer["id"], body))).status == 202
    with pytest.raises(ValueError, match="preserve"):
        asyncio.run(service.request_export(Request(viewer["id"], body | dict(request_id="changed", end_us=201))))
    other = service.sessions.start("v1")
    with pytest.raises(web.HTTPNotFound):
        asyncio.run(service.request_export(Request(other["id"], body | dict(request_id="stolen"))))


def test_view_signal_fanout_is_scoped_and_slow_readers_recover_from_snapshot(control):
    from edge.tests.test_live_signals import batch
    service, _ = control
    fast, slow, other = (asyncio.Queue(maxsize=2) for _ in range(3))
    service.signal_listeners = {"av-1": {fast, slow}, "av-2": {other}}
    viewer = service.sessions.start("av-1")
    for n in range(3):
        packet = batch(1_000_000 + n, "vehicle_monitor", {"brake": n})
        service.receive(packet.topic(), packet.wire())
        assert fast.get_nowait()["brake"][0]["value"] == n
    assert other.empty()
    assert slow.get_nowait() is None
    response = asyncio.run(service.view_signals(Request(viewer["id"], {})))
    assert [v["value"] for v in json.loads(response.body)["brake"]] == [0, 1, 2]
    service.sessions.stop(viewer["id"])
    with pytest.raises(web.HTTPGone):
        asyncio.run(service.stream_signals(Request(viewer["id"], {})))


def test_only_fresh_live_sync_can_trigger_media_handover(control):
    from fleetsentinel_ingest.live.sessions import peer_tag

    service, now = control
    service.sessions.direct = True
    tags = []
    for _ in range(2):
        v = service.sessions.start("v1")
        tags.append(peer_tag(service.sessions.negotiate(v["id"], v["stream"])))

    def reply(command):
        service.receive("fleet/v1/v1/reported", json.dumps(dict(
            vehicle_id="v1", command_id=command["command_id"], status="applied",
            live={"congested_peers": tags})))

    service.sync("v1")
    old = service.connection.sent[-1][1]
    service.sync("v1")
    late = max((command for _, command in service.connection.sent), key=lambda c: c["version"])
    reply(old)
    now[0] += 5001
    reply(late)
    assert service.sessions.get(v["id"])["route"] == "peer"
    service.sync("v1")
    current = service.connection.sent[-1][1]
    reply(current)
    assert service.sessions.get(v["id"])["route"] == "mediamtx"
    command = service.connection.sent[-1][1]
    assert command["channels"][0]["media"]
    assert len(command["channels"][0]["peers"]) == 2
    reply(current)
    assert service.connection.sent[-1][1] == command


def test_reconnect_grace_applies_only_to_active_viewers_of_the_same_camera(control):
    from types import SimpleNamespace

    service, _ = control
    service.sessions.direct = True
    service.signaling = SimpleNamespace(ice_servers=lambda: [])
    first = service.sessions.start("v1")
    service.sessions.start("v1", "CAM_BACK")
    assert not service.view(first["id"])["shared_camera"]
    second = service.sessions.start("v1")
    assert service.view(first["id"])["shared_camera"]
    service.sessions.stop(second["id"])
    assert not service.view(first["id"])["shared_camera"]


def test_immediate_congestion_notification_is_stream_scoped_fresh_and_idempotent(control):
    from fleetsentinel_ingest.live.sessions import peer_tag

    service, now = control
    service.sessions.direct = True
    peers = []
    for _ in range(2):
        view = service.sessions.start("v1")
        peers.append(peer_tag(service.sessions.negotiate(view["id"], view["stream"])))
    service.sync("v1")
    command_id = service.latest_sync["v1"][0]
    topic = "fleet/v1/v1/live/congestion"
    event = dict(command_id=command_id, stream=view["stream"], congested_peers=peers, severity="severe")
    service.receive(topic, b"invalid")
    service.receive("other/v1/v1/live/congestion", json.dumps(event))
    service.receive("fleet/v1/v2/live/congestion", json.dumps(event))
    service.receive(topic, json.dumps(event | {"stream": "stale"}))
    service.receive(topic, json.dumps(event | {"congested_peers": peers[:1]}))
    now[0] += 5001
    service.receive(topic, json.dumps(event))
    service.sync("v1")
    service.receive(topic, json.dumps(event))
    assert service.sessions.get(view["id"])["route"] == "peer"
    event["command_id"] = service.latest_sync["v1"][0]
    service.receive(topic, json.dumps(event))
    assert service.sessions.get(view["id"])["route"] == "mediamtx"
    version = service.latest_sync["v1"]
    service.receive(topic, json.dumps(event))
    assert service.latest_sync["v1"] == version
