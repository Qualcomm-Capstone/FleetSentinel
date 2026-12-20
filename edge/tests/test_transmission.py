"""Acquisition commits independently of upload timing and cloud availability."""
import subprocess
import sys

import pytest

from edge.tests.telemetry_fixtures import signal_payload
from fleetsentinel_ingest.collection_policy import Collector, Policy
from fleetsentinel_ingest.mqtt_contract import ack_for
from fleetsentinel_ingest.telemetry_codec import protobuf_row
from fleetsentinel_ingest.telemetry_store import CapacityError, TelemetryStore
from fleetsentinel_ingest.transmission import TransmissionScheduler
from edge.tests.test_mqtt_collection import sample


def times(batch):
    return [protobuf_row(r.kind, r.payload)["sensor_time"] for r in batch.records]


def test_normal_window_preserves_every_event_and_flushes_without_more_input(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        collector = Collector(store, Policy(normal_ms=10_000))
        sender = TransmissionScheduler(collector)
        for t in range(1000, 11000, 500):
            collector.observe(sample(t), now_ms=t)
            sender.tick(t)
        assert store.ring_count() == store.scheduled() == 20
        assert store.pending() == 0
        assert sender.tick(11000) == 20
        batch = store.batch("status")
        assert times(batch) == [t * 1000 for t in range(1000, 11000, 500)]
        assert store.scheduled() == 0
        assert store.pending() == 20  # Publishing alone does not release data.
        assert store.acknowledge(ack_for(batch))
        assert store.pending() == 0


def test_command_switches_pending_and_future_events_to_immediate_delivery(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c = Collector(store, clock=lambda: 1200)
        sender = TransmissionScheduler(c)
        c.observe(sample(1000), now_ms=1000)
        assert sender.tick(1200) == 0
        assert c.command(dict(command_id="live", vehicle_id="v1", type="collection_policy",
                              version=1, expires_at_ms=10000,
                              policy={"focus_ms": 0, "focus_until_ms": 5000}))["status"] == "applied"
        assert sender.tick(1200) == 1
        c.observe(sample(1300), now_ms=1300)
        assert sender.tick(1300) == 1
        assert times(store.batch("status")) == [1000000, 1300000]
        c.observe(sample(5000), now_ms=5000)
        assert sender.tick(5000) == 0
        assert sender.tick(15000) == 1


def test_full_outbox_does_not_prevent_local_admission_and_recovery(tmp_path):
    path = tmp_path / "edge.sqlite"
    with TelemetryStore(path, "v1", max_pending_bytes=len(signal_payload(b"x" * 100))) as store:
        store.enqueue("event", "signal", signal_payload(b"x" * 100), 0)
        c = Collector(store)
        for t in (1000, 1500, 2000):
            c.observe(sample(t), now_ms=t)
        assert TransmissionScheduler(c).tick(12000) == 0
        store.prune_ring(9999999)
        assert store.scheduled() == store.ring_count() == 3
    with TelemetryStore(path, "v1", max_pending_bytes=len(signal_payload(b"x" * 100))) as store:
        c = Collector(store)
        assert store.acknowledge(ack_for(store.batch("event")))
        received = []
        while store.scheduled():
            assert TransmissionScheduler(c).tick(12000) > 0
            batch = store.batch("status")
            received.extend(times(batch))
            store.acknowledge(ack_for(batch))
        assert received == [1000000, 1500000, 2000000]


def test_journal_capacity_backpressures_instead_of_evicting_undelivered_data(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1", max_ring_bytes=10) as store:
        store.record_local(b"123456", 0, delivery=("ego_pose", "signal"))
        with pytest.raises(CapacityError):
            store.record_local(b"abcdef", 1, delivery=("ego_pose", "signal"))
        assert store.ring_count() == store.scheduled() == 1


def test_process_death_before_window_end_keeps_individual_observations(tmp_path):
    path = tmp_path / "edge.sqlite"
    child = """
import os, sys
from fleetsentinel_ingest.telemetry_codec import protobuf_row
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.collection_policy import Collector
from edge.tests.test_mqtt_collection import sample
s = TelemetryStore(sys.argv[1], 'v1')
c = Collector(s)
for t in (1000, 1500, 2000): c.observe(sample(t), now_ms=t)
os._exit(73)
"""
    assert subprocess.run([sys.executable, "-c", child, str(path)]).returncode == 73
    with TelemetryStore(path, "v1") as store:
        assert store.scheduled() == store.ring_count() == 3
        c = Collector(store)
        assert TransmissionScheduler(c).tick(11000) == 3
        assert times(store.batch("status")) == [1000000, 1500000, 2000000]


def test_large_window_drains_in_bounded_batches_without_waiting_another_window(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c = Collector(store)
        for t in range(300):
            c.observe(sample(t), now_ms=t)
        sender = TransmissionScheduler(c)
        received = []
        for count in (128, 128, 44):
            assert sender.tick(10000) == count
            batch = store.batch("status")
            received.extend(times(batch))
            store.acknowledge(ack_for(batch))
        assert received == [t * 1000 for t in range(300)]


def test_anomaly_releases_live_data_and_its_focus_survives_restart(tmp_path):
    path = tmp_path / "edge.sqlite"
    with TelemetryStore(path, "v1") as store:
        c = Collector(store, Policy(focus_ms=0, anomaly_focus_ms=2000))
        c.observe(sample(1000), now_ms=1000)
        c.observe(sample(2000), now_ms=2000, anomaly=True)
        assert store.pending("event") == 1
        assert TransmissionScheduler(c).tick(2000) == 1
    with TelemetryStore(path, "v1") as store:
        c = Collector(store)
        c.observe(sample(2100), now_ms=2100)
        assert TransmissionScheduler(c).tick(2100) == 1
        assert c.policy.interval(3999) == 0
        c.observe(sample(4000), now_ms=4000)
        assert TransmissionScheduler(c).tick(4000) == 0
        assert TransmissionScheduler(c).tick(14000) == 1


def test_default_event_releases_immediately_then_batches_every_100ms(tmp_path):
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c = Collector(store)
        sender = TransmissionScheduler(c)
        c.observe(sample(1000), now_ms=1000, anomaly=True)
        assert times(store.batch("event")) == [1_000_000]
        for tick in (1010, 1060):
            c.observe(sample(tick), now_ms=tick)
        assert sender.tick(1109) == 0
        assert sender.tick(1110) == 2
        assert times(store.batch("status")) == [1_010_000, 1_060_000]


def test_live_lease_accelerates_only_selected_display_signals_then_expires(tmp_path):
    import json
    with TelemetryStore(tmp_path / "edge.sqlite", "v1") as store:
        c = Collector(store, Policy(channels=("ego_pose", "ms_imu")))
        sender = TransmissionScheduler(c)
        store.set_meta("live_desired", json.dumps({"channels": [{}], "expires_at_ms": 2000}))
        for channel in ("ego_pose", "ms_imu", "vehicle_monitor"):
            c.observe(sample(1000, channel), now_ms=1000)
        assert sender.tick(1099) == 0
        assert sender.tick(1100) == 1
        assert sender.tick(1500) == 1
        c.observe(sample(1950), now_ms=1950)
        assert sender.tick(2050) == 0
        assert sender.tick(2450) == 1
