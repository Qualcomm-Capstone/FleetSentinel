from fleetsentinel_ingest.live_signals import LiveSignals
from fleetsentinel_ingest.mqtt_contract import Batch, Record
from fleetsentinel_ingest.telemetry_codec import encode_signal


def batch(stamp, channel, values, stream="status"):
    payload = encode_signal(dict(scene_id="scene", channel=channel, sensor_time=stamp, log_time=stamp,
                                 values_num=values, values_vec={}, values_str={}))
    return Batch.create("av-1", "boot", stream, [Record(0, "signal", payload, 500)])


def test_live_signal_history_keeps_capture_order_and_excludes_backfill():
    signals = LiveSignals()
    signals.observe(batch(2_500_000, "vehicle_monitor", {"vehicle_speed": 18, "brake": 4}))
    signals.observe(batch(1_500_000, "steeranglefeedback", {"value": 0.2}))
    signals.observe(batch(2_400_000, "ego_pose", {"speed_mps": 3}))
    signals.observe(batch(2_550_000, "ego_pose", {"speed_mps": 20}, stream="history"))
    signals.observe(batch(2_500_000, "vehicle_monitor", {"vehicle_speed": 18, "brake": 4}))
    assert signals.snapshot("av-1") == {
        "speed": [dict(sensor_us=2_400_000, value=3, unit="m/s"),
                  dict(sensor_us=2_500_000, value=18, unit="km/h")],
        "brake": [dict(sensor_us=2_500_000, value=4, unit="bar")],
        "steering": [dict(sensor_us=1_500_000, value=0.2, unit="rad")],
    }
    assert signals.snapshot("av-2") == {}


def test_brake_transition_inside_one_camera_frame_is_preserved_on_redelivery():
    signals = LiveSignals()
    for t, v in [(1_035_000, 0), (1_042_000, 40), (1_039_000, 10), (1_042_000, 40)]:
        signals.observe(batch(t, "vehicle_monitor", {"brake": v}, stream="event"))
    assert [(v["sensor_us"], v["value"]) for v in signals.snapshot("av-1")["brake"]] == [
        (1_035_000, 0), (1_039_000, 10), (1_042_000, 40)]


def test_history_bounds_expire_old_arrivals_and_reconnect_snapshots_are_independent():
    signals = LiveSignals(limit=1)
    signals.observe(batch(1_000_000, "vehicle_monitor", {"brake": 3}))
    snapshot = signals.snapshot("av-1")
    signals.observe(batch(10_000_000, "vehicle_monitor", {"brake": 4}))
    assert not signals.observe(batch(1_400_000, "vehicle_monitor", {"brake": 5}))
    assert snapshot["brake"][0]["value"] == 3
    assert [v["value"] for v in signals.snapshot("av-1")["brake"]] == [4]
