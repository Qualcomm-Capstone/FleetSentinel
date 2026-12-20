"""Small, source-timestamped signal subset for incident MCAPs."""
from google.protobuf.descriptor_pb2 import FileDescriptorSet

from fleetsentinel_ingest.proto import ingest_pb2
from fleetsentinel_ingest.telemetry_codec import MESSAGE_TYPES, encode_signal, protobuf_bytes

_DESCRIPTOR_SET = FileDescriptorSet()
ingest_pb2.DESCRIPTOR.CopyToProto(_DESCRIPTOR_SET.file.add())
CONTEXT_SCHEMAS = {
    kind: (message.DESCRIPTOR.full_name, "protobuf", _DESCRIPTOR_SET.SerializeToString())
    for kind, message in MESSAGE_TYPES.items()
}
SIGNAL_TOPIC = "/context/signal"
SAMPLE_INTERVAL_US = 50_000

# The high-rate CAN bus includes channels unrelated to incident reconstruction.
# Preserve the selected measurements and source units, with a 20 Hz ceiling per channel.
_FIELDS = {
    "ego_pose": {"lat", "lon", "altitude_m", "speed_mps", "translation", "rotation", "webots_position"},
    "pose": {"pos", "orientation", "vel", "accel", "rotation_rate"},
    "ms_imu": {"linear_accel", "rotation_rate", "roll_pitch_yaw", "orientation"},
    "fleet_status": {"speed_mps", "steering_rad", "brake_command", "mission_active",
                     "planned_stop", "sensor_healthy"},
    "vehicle_monitor": {"vehicle_speed", "gear_position", "steering", "brake", "brake_switch", "throttle", "yaw_rate"},
    "steeranglefeedback": {"value"},
    "zoesensors": {"brake_sensor", "throttle_sensor"},
}


def selected_signal(row):
    fields = _FIELDS.get(row["channel"])
    if fields is None:
        return None
    return row | {
        key: {name: value for name, value in row[key].items() if name in fields}
        for key in ("values_num", "values_vec")
    }


def append_signal(recorder, row):
    recorder.append(row["sensor_time"], SIGNAL_TOPIC, protobuf_bytes(encode_signal(row)),
                    message_encoding="protobuf", schema=CONTEXT_SCHEMAS["signal"])
