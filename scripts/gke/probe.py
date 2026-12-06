"""Exercise real mTLS, local SQLite and the bridge ACK path without a physical Pi."""
from pathlib import Path
import time
import uuid
from lab import local_port

from fleetsentinel_ingest.mqtt_runtime import Connection, EdgePump
from fleetsentinel_ingest.proto.ingest_pb2 import VehicleSignal
from fleetsentinel_ingest.telemetry_codec import local_bytes
from fleetsentinel_ingest.telemetry_store import TelemetryStore

root = Path("build/gke-lab")
pki = root / "pki"
vehicle = "vehicle-0001"
conn = Connection(vehicle, "127.0.0.1", local_port("mqtt"), pki / "ca.crt", pki / f"{vehicle}.crt",
                  pki / f"{vehicle}.key", [f"fleet/v1/{vehicle}/ack/+"])
store = TelemetryStore(root / f"probe-{uuid.uuid4().hex}.sqlite", vehicle)
pump = EdgePump(store, conn.publish)
try:
    conn.start()
    for _ in range(100):
        if conn.online:
            break
        time.sleep(.1)
    if not conn.online:
        raise TimeoutError("mTLS connection")
    for index in range(120):
        now = time.time_ns() // 1000
        record = VehicleSignal(channel="speed", scene_id="mtls-probe", sensor_time=now, log_time=now)
        record.values_num["speed"] = index % 50
        store.enqueue("event", "signal", local_bytes(record), now // 1000)
    for _ in range(600):
        conn.drain(pump.receive)
        if store.pending() == 0:
            break
        pump.tick(int(time.monotonic() * 1000))
        time.sleep(.05)
    if store.pending():
        raise TimeoutError(f"{store.pending()} records without application ACK")
    print(uuid.uuid5(uuid.NAMESPACE_URL, f"fleet:v1:{vehicle}:{store.boot_id}:event"))
finally:
    conn.close()
    store.close()
