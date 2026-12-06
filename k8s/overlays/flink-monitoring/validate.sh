#!/usr/bin/env bash
# Only run on the isolated local kind installation.
set -euo pipefail
config=${FLEET_KUBECONFIG:-"$HOME/.kube/fleetsentinel-observe.yaml"}
k=(kubectl --kubeconfig "$config" --context kind-fleetsentinel-observe -n fleetsentinel)
dir=${1:?usage: validate.sh OUTPUT_DIRECTORY}
mkdir -p "$dir"
rate=${FLEET_VALIDATION_RATE:-600}
if ! [[ "$rate" =~ ^[1-9][0-9]*$ ]]; then
  echo 'FLEET_VALIDATION_RATE must be a positive integer' >&2
  exit 1
fi
for mode in steady delay restart; do
  if [[ -e "$dir/$mode.json" ]]; then
    echo "Use a fresh result directory: $dir/$mode.json exists" >&2
    exit 1
  fi
done
"${k[@]}" rollout status deployment/flink-validation --timeout=2m
"${k[@]}" exec -i deploy/flink-validation -- python - <<'CHECK_JOBS'
import json, time, urllib.request
def get(path):
    with urllib.request.urlopen("http://flink-jobmanager:8081" + path, timeout=3) as r:
        return json.load(r)
for attempt in range(90):
    try:
        jobs = get("/jobs/overview")["jobs"]
        running = {j["name"]: j for j in jobs if j["state"] == "RUNNING"}
        def ready(name):
            if name not in running:
                return False
            path = "/jobs/" + running[name]["jid"]
            return (all(v["parallelism"] == 2 for v in get(path)["vertices"])
                    and get(path + "/checkpoints")["counts"]["completed"] >= 2)
        if all(ready(name)
               for name in ("fleetsentinel-alerts", "fleetsentinel-storage")):
            break
    except (OSError, ValueError):
        pass
    time.sleep(2)
else:
    raise SystemExit("Both jobs must have parallelism two and two completed checkpoints")
CHECK_JOBS
for mode in steady delay restart; do
  status=0
  python3 "$(dirname "$0")/validation/run.py" "$mode" "$rate" "${k[@]}" > "$dir/$mode.pending" || status=$?
  if [[ -s "$dir/$mode.pending" ]]; then
    mv "$dir/$mode.pending" "$dir/$mode.json"
  fi
  if ((status)); then exit "$status"; fi
done
