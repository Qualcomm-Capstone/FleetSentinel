"""Protobuf MQTT framing, bounds, and durable acknowledgement."""
import hashlib
import json

import pytest

from edge.tests.fake_bridge import FakeBridge
from fleetsentinel_ingest.mqtt_contract import MAX_BYTES, MAX_RECORDS, PROTOBUF_MAGIC, Batch, Record
from fleetsentinel_ingest.proto import ingest_pb2
from fleetsentinel_ingest.telemetry_codec import local_bytes
from fleetsentinel_ingest.telemetry_store import CapacityError, TelemetryStore
from edge.tests.telemetry_fixtures import signal_payload


TOPIC = "fleet/v1/vehicle-1/up/status"


def frame(body):
    return PROTOBUF_MAGIC + hashlib.sha256(PROTOBUF_MAGIC + body).digest() + body


def signal_batch(data):
    return Batch.create("vehicle-1", "boot", "status", [Record(0, "signal", signal_payload(data))])


@pytest.mark.parametrize("stream", ["event", "status", "history"])
def test_roundtrip_preserves_payload_values_and_extreme_identifiers(stream):
    records = [Record(2**63 - 2, "signal", signal_payload(bytes(range(256))), 100),
               Record(2**63 - 1, "perception", local_bytes(ingest_pb2.PerceptionObject()), 60000)]
    batch = Batch.create("v" * 80, "b" * 80, stream, records)
    assert Batch.parse(batch.wire(), batch.topic()) == batch
    assert Batch.parse(batch.wire(), batch.topic()).wire() == batch.wire()


def test_every_truncation_and_digest_corruption_is_rejected():
    wire = signal_batch(b"sample").wire()
    for end in range(len(wire)):
        with pytest.raises(ValueError):
            Batch.parse(wire[:end], TOPIC)
    for offset in (4, len(PROTOBUF_MAGIC), len(wire) - 1):
        damaged = bytearray(wire)
        damaged[offset] ^= 1
        with pytest.raises(ValueError):
            Batch.parse(bytes(damaged), TOPIC)
    with pytest.raises(ValueError, match="topic identity mismatch"):
        Batch.parse(wire, "fleet/v1/vehicle-2/up/status")


@pytest.mark.parametrize("body", [b"", b"\\x80", b"\\xff" * 10, b"\\x02\\xff"])
def test_malformed_protobuf_with_valid_checksum_is_rejected(body):
    with pytest.raises(ValueError):
        Batch.parse(frame(body), TOPIC)


@pytest.mark.parametrize("wire", [b'{"version":1}', b"FSMQ\\x02obsolete"])
def test_old_batch_formats_are_rejected(wire):
    with pytest.raises(ValueError, match="expected Protobuf v3"):
        Batch.parse(wire, TOPIC)


def test_exact_wire_size_boundary(tmp_path):
    oversized = signal_batch(b"x" * MAX_BYTES)
    overhead = len(oversized.wire()) - MAX_BYTES
    exact = signal_batch(b"x" * (MAX_BYTES - overhead))
    assert len(exact.wire()) == MAX_BYTES
    assert Batch.parse(exact.wire(), TOPIC) == exact
    with pytest.raises(ValueError, match="byte limit"):
        Batch.parse(exact.wire() + b"\\x00", TOPIC)
    with TelemetryStore(tmp_path / "edge.sqlite", "vehicle-1") as store:
        with pytest.raises(CapacityError):
            store.enqueue("history", "signal", signal_payload(b"x" * MAX_BYTES), 0)


@pytest.mark.parametrize("invalid", ["empty", "too_many", "sequence_gap", "overflow", "interval", "no_body"])
def test_semantically_invalid_batches_are_rejected(invalid):
    batch = ingest_pb2.MqttTelemetryBatch(vehicle_id="vehicle-1", boot_id="boot", stream="status")
    record = batch.records.add(report_interval_ms=1000, signal=ingest_pb2.VehicleSignal(channel="test"))
    if invalid == "empty":
        batch.ClearField("records")
    elif invalid == "too_many":
        for seq in range(1, MAX_RECORDS + 1):
            batch.records.add(seq=seq, report_interval_ms=1000, signal=record.signal)
    elif invalid == "sequence_gap":
        batch.records.add(seq=2, report_interval_ms=1000, signal=record.signal)
    elif invalid == "overflow":
        record.seq = 2**63
    elif invalid == "interval":
        record.report_interval_ms = 99
    else:
        record.ClearField("signal")
    with pytest.raises(ValueError):
        Batch.parse(frame(batch.SerializeToString()), TOPIC)


def test_protobuf_batch_restarts_and_releases_only_after_both_kafka_writes(tmp_path):
    path = tmp_path / "edge.sqlite"
    signal = ingest_pb2.VehicleSignal(scene_id="scene", channel="ego_pose", sensor_time=1234)
    signal.values_vec["translation"].values.extend([0.01, 2.0, 3.0])
    perception = ingest_pb2.PerceptionObject(scene_id="scene", track_id="car")
    with TelemetryStore(path, "vehicle-1") as store:
        store.enqueue("status", "signal", local_bytes(signal), 1001)
        store.enqueue("status", "perception", local_bytes(perception), 1002)
        wire = store.batch("status").wire()

    parsed = ingest_pb2.MqttTelemetryBatch.FromString(wire[len(PROTOBUF_MAGIC) + 32:])
    assert parsed.records[0].signal == signal
    assert parsed.records[1].perception == perception

    class Kafka:
        def __init__(self):
            self.writes = []

        def send(self, topic, key, payload, headers, completed):
            self.writes.append((payload, dict(headers), completed))

    kafka = Kafka()
    acks = []
    bridge = FakeBridge(kafka, lambda topic, data: acks.append(json.loads(data)))
    with TelemetryStore(path, "vehicle-1") as store:
        assert store.batch("status").wire() == wire
        assert bridge.receive(TOPIC, wire)
        signal_value, signal_headers, signal_done = kafka.writes[0]
        object_payload, object_headers, object_done = kafka.writes[1]
        assert signal_headers["payload_format"] == object_headers["payload_format"] == b"protobuf-v1"
        assert ingest_pb2.VehicleSignal.FromString(signal_value) == signal
        assert ingest_pb2.PerceptionObject.FromString(object_payload) == perception
        signal_done(None)
        assert not acks
        object_done(None)
        assert store.acknowledge(acks[0])
        assert store.pending() == 0
