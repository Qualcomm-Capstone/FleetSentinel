#!/usr/bin/env bash
# Use an idle local cluster and measure the source counter delta across two scrapes.
set -euo pipefail
config=${FLEET_KUBECONFIG:-"$HOME/.kube/fleetsentinel-observe.yaml"}
k=(kubectl --kubeconfig "$config" --context kind-fleetsentinel-observe -n fleetsentinel)
url=${PROM_URL:-http://localhost:19102}
snapshot() {
  curl --fail --silent --get "$url/api/v1/query" --data-urlencode 'query=sum by(job_name)(fs_flink_source_records_total)' |
    python3 -c 'import sys,json; r=json.load(sys.stdin)["data"]["result"]; print(json.dumps({v["metric"]["job_name"]:int(float(v["value"][1])) for v in r}))'
}
before=$(snapshot)
"${k[@]}" exec -i deploy/flink-validation -- python - <<'PY'
import time,uuid
from confluent_kafka import Producer
from ingest_pb2 import VehicleSignal
producer=Producer({"bootstrap.servers":"kafka-0.kafka:9092"})
run=uuid.uuid4().hex
errors=[]
for n in range(2000):
    vehicle=f"probe-{n%10}"
    stamp=time.time_ns()//1000
    signal=VehicleSignal(scene_id="source-check",channel="speed",log_time=stamp,sensor_time=stamp)
    headers=dict(vehicle_id=vehicle,boot_id=run,seq=str(n),kind="RECORD_KIND_SIGNAL",payload_format="protobuf-v1")
    producer.produce("telemetry.records",key=vehicle,value=signal.SerializeToString(),headers=headers,
                     on_delivery=lambda err,msg: errors.append(err) if err else None)
assert producer.flush(15)==0 and not errors
PY
for n in {1..20}; do
  after=$(snapshot)
  if python3 - "$before" "$after" <<'PY'
import json,sys
before,after=map(json.loads,sys.argv[1:])
jobs=("fleetsentinel_alerts","fleetsentinel_storage")
if all(j in before and j in after and after[j]-before[j]==2000 for j in jobs):
    print(json.dumps({"sent":2000,"sourceRecords":{j:after[j]-before[j] for j in jobs}}))
    sys.exit(0)
sys.exit(1)
PY
  then exit 0; fi
  sleep 3
done
echo "Source counters did not match the 2000 input records: $before -> $after" >&2
exit 1
