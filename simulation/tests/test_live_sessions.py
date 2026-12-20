import pytest

from simulation.control.sessions import LiveSessions, SessionError
from fleetsentinel_ingest.live.contract import peer_tag, validate_live_command


@pytest.fixture
def sessions(tmp_path):
    clock = [1_000_000]
    service = LiveSessions(tmp_path / "live.sqlite", clock_ms=lambda: clock[0])
    yield service, clock
    service.close()


def test_two_viewers_share_publisher_but_switch_and_stop_independently(sessions):
    service, _ = sessions
    a = service.start("car-1")
    b = service.start("car-1")
    assert a["stream"] == b["stream"]
    assert service.desired("car-1")[0]["viewers"] == 2
    switched = service.change(a["id"], camera="CAM_BACK")
    assert switched["stream"] != b["stream"]
    assert len(service.desired("car-1")) == 2
    service.stop(a["id"])
    assert service.desired("car-1") == [dict(camera="CAM_FRONT", stream=b["stream"], viewers=1)]
    assert service.get(b["id"])["ended"] is None


def test_presence_does_not_extend_ten_minute_budget(sessions):
    service, clock = sessions
    view = service.start("car-1")
    service.change(view["id"], frame_received=True)
    for _ in range(59):
        clock[0] += 10_000
        service.change(view["id"])
    clock[0] += 10_000
    assert service.get(view["id"])["ended"] == "EXPIRED"
    assert not service.desired("car-1")
    with pytest.raises(SessionError):
        service.change(view["id"], renew=True)


def test_renew_one_viewer_does_not_extend_another(sessions):
    service, clock = sessions
    a, b = service.start("car-1"), service.start("car-1")
    service.change(a["id"], frame_received=True)
    service.change(b["id"], frame_received=True)
    for _ in range(59):
        clock[0] += 10_000
        service.change(a["id"])
        service.change(b["id"])
    service.change(a["id"], renew=True)
    clock[0] += 10_000
    assert service.get(a["id"])["ended"] is None
    assert service.get(b["id"])["ended"] == "EXPIRED"
    assert service.desired("car-1")[0]["viewers"] == 1


def test_browser_crash_and_new_viewer_cannot_reuse_old_publish_capability(sessions):
    service, clock = sessions
    first = service.start("car-1")
    clock[0] += 20_000
    assert service.get(first["id"])["ended"] == "DISCONNECTED"
    assert service.start("car-1")["stream"] != first["stream"]


def test_versions_survive_restart_and_commands_are_vehicle_scoped(tmp_path):
    path = tmp_path / "live.sqlite"
    with_service = LiveSessions(path)
    with_service.start("car-1")
    first = with_service.command("car-1")
    with_service.close()
    service = LiveSessions(path)
    second = service.command("car-1")
    assert second["version"] > first["version"]
    validate_live_command(second)
    second["vehicle_id"] = "car-2"
    with pytest.raises(ValueError, match="identity"):
        validate_live_command(second)
    service.close()


def test_pending_connection_expires_in_thirty_seconds_despite_heartbeats(sessions):
    service, clock = sessions
    view = service.start("car-1")
    for _ in range(5):
        clock[0] += 5_000
        service.change(view["id"])
    clock[0] += 5_000
    assert service.get(view["id"])["ended"] == "START_TIMEOUT"
    assert not service.desired("car-1")
    with pytest.raises(SessionError):
        service.change(view["id"], frame_received=True)
    fresh = service.start("car-1")
    assert fresh["id"] != view["id"] and fresh["stream"] != view["stream"]


def test_receiving_picture_ends_start_deadline_and_switch_starts_new_deadline(sessions):
    service, clock = sessions
    view = service.start("car-1")
    service.change(view["id"], frame_received=True)
    for _ in range(6):
        clock[0] += 10_000
        assert service.change(view["id"])["ended"] is None
    switched = service.change(view["id"], camera="CAM_BACK")
    assert switched["first_frame_ms"] is None
    assert switched["connect_until_ms"] == clock[0] + 30_000


def test_uplink_is_vehicle_wide_and_handover_is_per_viewer(tmp_path):
    sessions = LiveSessions(tmp_path / "live.sqlite", direct=True, uplink_bps=6_000_000)
    try:
        front = sessions.start("vehicle-1")
        second = sessions.start("vehicle-1")
        assert front["route"] == second["route"] == "peer"
        a, b = [sessions.negotiate(v["id"], v["stream"]) for v in (front, second)]
        assert a not in str(sessions.get(front["id"]))
        back = sessions.start("vehicle-1", "CAM_BACK")
        assert back["route"] == "peer"
        third = sessions.start("vehicle-1")
        assert third["route"] == "mediamtx"
        assert sessions.get(back["id"])["route"] == "peer"
        def targets():
            command = sessions.command("vehicle-1")
            validate_live_command(command)
            return next(c for c in command["channels"] if c["camera"] == "CAM_FRONT")
        assert targets()["media"] and set(targets()["peers"]) == {a, b}
        assert not sessions.switched_to_relay(front["id"], back["stream"])
        sessions.change(front["id"], frame_received=True)
        assert set(targets()["peers"]) == {a, b}
        assert sessions.switched_to_relay(front["id"], front["stream"])
        assert targets()["peers"] == [b]
        sessions.stop(third["id"])
        sessions.stop(front["id"])
        assert sessions.get(second["id"])["route"] == "mediamtx"
        sessions.stop(second["id"])
        assert sessions.start("vehicle-1")["route"] == "peer"
    finally:
        sessions.close()


def test_admission_and_stale_offers_cannot_replace_existing_stream(tmp_path):
    sessions = LiveSessions(tmp_path / "live.sqlite", direct=True, uplink_bps=100_000)
    try:
        view = sessions.start("vehicle-1")
        first = sessions.negotiate(view["id"], view["stream"])
        with pytest.raises(SessionError, match="uplink"):
            sessions.start("vehicle-1")
        target, = sessions.command("vehicle-1")["channels"]
        assert target["peers"] == [first] and not target["media"]
        sessions.change(view["id"], camera="CAM_BACK")
        with pytest.raises(SessionError, match="stale"):
            sessions.negotiate(view["id"], view["stream"])
        assert sessions.command("vehicle-1")["channels"][0]["peers"] == []
    finally:
        sessions.close()


def test_turn_credentials_expire_and_do_not_expose_shared_secret():
    import base64
    import hmac
    import time
    from simulation.control.signaling import Signaling
    with pytest.raises(ValueError, match="HTTPS"):
        Signaling("http://remote.invalid", "x" * 32)
    service = Signaling("https://signal.test", "x" * 32, stun="stun:ice.test", turn="turn:ice.test",
                        turn_secret="shared-key")
    stun, turn = service.ice_servers()
    assert stun == {"urls": "stun:ice.test"}
    assert 890 <= int(turn["username"].split(":")[0]) - int(time.time()) <= 900
    assert base64.b64decode(turn["credential"]) == hmac.digest(b"shared-key", turn["username"].encode(), "sha1")
    assert "shared-key" not in str(turn)


def test_dynamic_handover_requires_two_current_peers_on_one_camera(tmp_path):
    service = LiveSessions(tmp_path / "live.sqlite", direct=True)
    try:
        def join(camera):
            v = service.start("car", camera)
            return v, peer_tag(service.negotiate(v["id"], v["stream"]))

        front, a = join("CAM_FRONT")
        back, b = join("CAM_BACK")
        assert not service.relieve_congestion("car", [a, b])
        other, c = join("CAM_FRONT")
        assert not service.relieve_congestion("car", [a, a])
        replacement = peer_tag(service.negotiate(other["id"], other["stream"]))
        assert not service.relieve_congestion("car", [a, c])
        assert service.relieve_congestion("car", [a, replacement])
        assert not service.relieve_congestion("car", [a, replacement])
        assert service.get(front["id"])["route"] == "mediamtx"
        assert service.get(back["id"])["route"] == "peer"
        target = next(t for t in service.command("car")["channels"] if t["camera"] == "CAM_FRONT")
        assert target["media"] and len(target["peers"]) == 2
    finally:
        service.close()


def test_congestion_handover_reserves_an_extra_encoder(tmp_path):
    service = LiveSessions(tmp_path / "live.sqlite", direct=True, uplink_bps=200_000, stream_bps=100_000)
    try:
        tags = []
        for _ in range(2):
            v = service.start("car")
            tags.append(peer_tag(service.negotiate(v["id"], v["stream"])))
        assert not service.relieve_congestion("car", tags)
        assert service.get(v["id"])["route"] == "peer"
    finally:
        service.close()
