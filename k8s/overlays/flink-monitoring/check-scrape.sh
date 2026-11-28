#!/usr/bin/env bash
# Verify Grafana's throughput query on loss and return of both scrape targets.
set -euo pipefail
config=${FLEET_KUBECONFIG:-"$HOME/.kube/fleetsentinel-observe.yaml"}
k=(kubectl --kubeconfig "$config" --context kind-fleetsentinel-observe -n fleetsentinel)
url=${PROM_URL:-http://localhost:19102}
query='sum by(job_name)(rate(fs_flink_source_records_total[25s]))'
count() {
  curl --fail --silent --get "$url/api/v1/query" --data-urlencode "query=$query" |
    python3 -c 'import json,sys; r=json.load(sys.stdin); assert r["status"]=="success"; print(len(r["data"]["result"]))'
}
restore() {
  "${k[@]}" patch podmonitor flink --type=json -p '[{"op":"remove","path":"/spec/selector/matchLabels/scrape-check"}]' >/dev/null
}
wait_for() {
  for n in {1..80}; do
    if [[ "$(count)" == "$1" ]]; then date -u "+%Y-%m-%dT%H:%M:%SZ series=$1"; return; fi
    sleep 2
  done
  return 1
}
wait_for 2
"${k[@]}" patch podmonitor flink --type=json -p '[{"op":"add","path":"/spec/selector/matchLabels/scrape-check","value":"disabled"}]' >/dev/null
trap restore EXIT
wait_for 0
restore
trap - EXIT
wait_for 2
