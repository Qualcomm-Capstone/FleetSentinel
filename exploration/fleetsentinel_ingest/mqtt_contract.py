"""Versioned, bounded MQTT upload contract. PUBACK is not a storage receipt."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field

from google.protobuf.message import DecodeError

from .proto import ingest_pb2
from .telemetry_codec import MESSAGE_TYPES, is_protobuf, local_bytes, protobuf_bytes

MAX_BYTES = 64 * 1024
MAX_RECORDS = 128
STREAMS = ("event", "status", "history")
PROTOBUF_MAGIC = b"FSMQ\x03"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def identity(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", value):
        raise ValueError("invalid identity")
    return value


@dataclass(frozen=True)
class Record:
    seq: int
    kind: str
    payload: bytes
    report_interval_ms: int = 1000

    def validate(self):
        if type(self.seq) is not int or not 0 <= self.seq < 2**63:
            raise ValueError("invalid sequence")
        if self.kind not in ("signal", "perception"):
            raise ValueError("unsupported kind")
        if type(self.report_interval_ms) is not int or not 100 <= self.report_interval_ms <= 60000:
            raise ValueError("invalid reporting interval")
        if not isinstance(self.payload, bytes) or not is_protobuf(self.payload):
            raise ValueError("expected a local Protobuf telemetry record")


@dataclass(frozen=True)
class Batch:
    vehicle_id: str
    boot_id: str
    stream: str
    records: tuple[Record, ...]
    batch_id: str
    _wire_body: bytes = field(repr=False, compare=False)

    @classmethod
    def create(cls, vehicle_id, boot_id, stream, records):
        records = tuple(records)
        cls._validate(vehicle_id, boot_id, stream, records)
        batch = ingest_pb2.MqttTelemetryBatch(vehicle_id=vehicle_id, boot_id=boot_id, stream=stream)
        for record in records:
            item = batch.records.add(seq=record.seq, report_interval_ms=record.report_interval_ms)
            message = MESSAGE_TYPES[record.kind].FromString(protobuf_bytes(record.payload))
            getattr(item, record.kind).CopyFrom(message)
        body = batch.SerializeToString(deterministic=True)
        digest = hashlib.sha256(PROTOBUF_MAGIC + body).hexdigest()
        return cls(vehicle_id, boot_id, stream, records, digest, body)

    @staticmethod
    def _validate(vehicle_id, boot_id, stream, records):
        identity(vehicle_id)
        identity(boot_id)
        if stream not in STREAMS or not 1 <= len(records) <= MAX_RECORDS:
            raise ValueError("invalid stream or record count")
        for record in records:
            record.validate()
        if any(b.seq != a.seq + 1 for a, b in zip(records, records[1:])):
            raise ValueError("batch sequence must be contiguous")

    def wire(self):
        return PROTOBUF_MAGIC + bytes.fromhex(self.batch_id) + self._wire_body

    def topic(self):
        return f"fleet/v1/{self.vehicle_id}/up/{self.stream}"

    @classmethod
    def parse(cls, data, topic):
        if len(data) > MAX_BYTES:
            raise ValueError("batch exceeds byte limit")
        if not data.startswith(PROTOBUF_MAGIC):
            raise ValueError("unsupported MQTT batch; expected Protobuf v3")
        try:
            return cls._parse_protobuf(data, topic)
        except DecodeError as exc:
            raise ValueError("malformed Protobuf batch") from exc

    @classmethod
    def _parse_protobuf(cls, data, topic):
        body_start = len(PROTOBUF_MAGIC) + 32
        if len(data) <= body_start:
            raise ValueError("truncated Protobuf batch")
        digest, body = data[len(PROTOBUF_MAGIC):body_start], data[body_start:]
        if hashlib.sha256(PROTOBUF_MAGIC + body).digest() != digest:
            raise ValueError("digest mismatch")
        value = ingest_pb2.MqttTelemetryBatch.FromString(body)
        records = []
        for item in value.records:
            kind = item.WhichOneof("body")
            if kind not in MESSAGE_TYPES:
                raise ValueError("missing telemetry body")
            records.append(Record(item.seq, kind, local_bytes(getattr(item, kind)), item.report_interval_ms))
        cls._validate(value.vehicle_id, value.boot_id, value.stream, records)
        # Protobuf does not guarantee identical wire order across implementations.
        # Hash and retransmit the received bytes without reserializing them.
        batch = cls(value.vehicle_id, value.boot_id, value.stream, tuple(records), digest.hex(), body)
        if batch.topic() != topic:
            raise ValueError("topic identity mismatch")
        return batch


def ack_for(batch):
    return dict(version=1, vehicle_id=batch.vehicle_id, boot_id=batch.boot_id,
                stream=batch.stream, batch_id=batch.batch_id,
                first_seq=batch.records[0].seq, last_seq=batch.records[-1].seq)
