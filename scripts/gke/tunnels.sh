#!/usr/bin/env bash
# Foreground supervisor. Localhost only, reconnect after a pod change.
source "$(dirname "$0")/common.sh"
forward() {
  local child=
  trap 'if [[ -n $child ]]; then kill "$child" 2>/dev/null || true; fi; exit' INT TERM EXIT
  while true; do
    kubectl --context="$context" -n "$1" port-forward --address 127.0.0.1 "svc/$2" "$3" &
    child=$!
    wait "$child" || true
    child=
    sleep 3
  done
}
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT
trap 'exit' INT TERM
while read -r spec; do
  IFS=/ read -r ns svc ports <<<"$spec"
  forward "$ns" "$svc" "$ports" >"$state/forward-$svc.log" 2>&1 &
  pids+=($!)
done < <(python3 scripts/gke/lab.py forwards)
echo "$$" > "$state/tunnels.pid"
wait
