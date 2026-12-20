"""Encode shared telemetry for transport and durable local storage."""

from .proto import ingest_pb2

# Only local SQLite/WAL records carry this format marker.
LOCAL_PROTOBUF_PREFIX = b"\xff\x00FSP\x01"
MESSAGE_TYPES = {"signal": ingest_pb2.VehicleSignal, "perception": ingest_pb2.PerceptionObject}


def is_protobuf(payload):
    return payload.startswith(LOCAL_PROTOBUF_PREFIX)


def protobuf_bytes(payload):
    if not is_protobuf(payload):
        raise ValueError("expected a local Protobuf record")
    return payload[len(LOCAL_PROTOBUF_PREFIX):]


def local_bytes(message):
    return LOCAL_PROTOBUF_PREFIX + message.SerializeToString(deterministic=True)


def encode_signal(row):
    message = ingest_pb2.VehicleSignal(
        scene_id=row["scene_id"], channel=row["channel"],
        sensor_time=row["sensor_time"], log_time=row["log_time"],
        values_num=row["values_num"], values_str=row["values_str"],
    )
    for name, vector in row["values_vec"].items():
        message.values_vec[name].values.extend(vector)
    return local_bytes(message)


def encode_perception(row):
    fields = dict(row)
    if fields.get("attribute") is None:
        fields.pop("attribute", None)
    return local_bytes(ingest_pb2.PerceptionObject(**fields))


def protobuf_row(kind, payload):
    return decode_protobuf(kind, protobuf_bytes(payload))


def decode_protobuf(kind, payload):
    message = MESSAGE_TYPES[kind].FromString(payload)
    if kind == "signal":
        return {
            "scene_id": message.scene_id, "channel": message.channel,
            "sensor_time": message.sensor_time, "log_time": message.log_time,
            "values_num": dict(message.values_num), "values_str": dict(message.values_str),
            "values_vec": {key: list(value.values) for key, value in message.values_vec.items()},
        }
    return {
        field.name: (None if field.name == "attribute" and not message.HasField("attribute")
                     else getattr(message, field.name))
        for field in message.DESCRIPTOR.fields
    }
