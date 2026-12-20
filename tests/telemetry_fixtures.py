from fleetsentinel_ingest.proto import ingest_pb2
from fleetsentinel_ingest.telemetry_codec import local_bytes


def signal_payload(value: bytes) -> bytes:
    return local_bytes(ingest_pb2.VehicleSignal(scene_id=value.decode("latin-1"), channel="test"))
