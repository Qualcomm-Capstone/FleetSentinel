#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
guard
mode=${1:-save}
case "$mode" in
  restore)
    [[ -s "$state/savepoints.json" && -s "$state/installed-submit.yaml" ]] || {
      echo "Missing installed release or savepoints. Use restore-only with the correct release." >&2
      exit 1
    }
    scripts/gke/cluster.sh
    for item in sts/kafka sts/clickhouse deploy/flink-validation deploy/flink-jobmanager deploy/flink-taskmanager; do
      fleet rollout status "$item" --timeout=5m
    done
    scripts/gke/isr.sh ;;
  verify|save|pause|stop|start|restore-only|restore-installed) ;;
  *) echo 'Use verify, save, pause, stop, start, restore-only or restore' >&2; exit 2 ;;
esac

# The API tunnel belongs to this invocation. Never reuse an unrelated local listener.
log=$(mktemp "$state/session.XXXXXX")
kube=(kubectl --context="$context" -n fleetsentinel)
"${kube[@]}" port-forward --address=127.0.0.1 svc/flink-jobmanager :8081 > "$log" 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
for n in {1..50}; do
  kill -0 "$pid"
  port=$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) .*/\1/p' "$log" | head -1)
  if [[ -n "$port" ]] && curl -fsS --max-time 3 "http://127.0.0.1:$port/overview" >/dev/null; then break; fi
  sleep 1
done
kill -0 "$pid"
[[ -n "$port" ]] || exit 1
session() { python3 scripts/gke/sessions.py "$1" "$bucket" "$port" "${2:-submit.yaml}"; }
case "$mode" in
  start|restore|restore-only|restore-installed)
    manifest=submit.yaml
    if [[ "$mode" == restore || "$mode" == restore-installed ]]; then manifest=installed-submit.yaml; fi
    job=$(session "$mode" "$manifest" | fleet create -f - -o name)
    fleet wait --for=condition=complete "$job" --timeout=6m
    if [[ "$mode" == start ]]; then session verify; else session verify-restore; fi
    if [[ "$manifest" == submit.yaml ]]; then cp "$state/submit.yaml" "$state/installed-submit.yaml"; fi ;;
  pause)
    if [[ ! -s "$state/installed-submit.yaml" ]]; then
      # Legacy installations used a single named submit Job and no release file.
      image=$(fleet get job flink-submit-pipelines -o jsonpath='{.spec.template.spec.containers[?(@.name=="submit")].image}')
      [[ "$image" == "$repo/flink:"* ]] || exit 1
      TAG="${image##*:}" scripts/gke/render.sh
      cp "$state/submit.yaml" "$state/installed-submit.yaml"
    fi
    session stop
    gc container clusters resize "$name" --node-pool=default-pool --num-nodes=0 --zone="$zone" ;;
  *) session "$mode" ;;
esac
