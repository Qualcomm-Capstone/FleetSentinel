#!/usr/bin/env bash
# Update only the observer container and its volume, preserving installed application images.
source "$(dirname "$0")/common.sh"
guard
[[ -s "$state/installed-submit.yaml" ]] || {
  echo 'Missing verified release. Run the coordinated upgrade first.' >&2
  exit 1
}
scripts/gke/render.sh
scripts/gke/session.sh verify
scripts/gke/isr.sh >/dev/null
targets=(deployment/flink-validation statefulset/mqtt statefulset/clickhouse statefulset/kafka deployment/flink-jobmanager)
patch_meter() {
  local resource=$1
  shift
  fleet patch "$resource" --type=strategic --patch-file "$state/observer-${resource#*/}.yaml" "$@"
}
k apply --dry-run=server -f "$state/observer-config.yaml" >/dev/null
for item in "${targets[@]}"; do patch_meter "$item" --dry-run=server; done
k apply -f "$state/observer-config.yaml"
scripts/gke/session.sh stop
trap 'echo "Observer rollout interrupted. Check workloads before session.sh restore-installed." >&2' ERR
for item in "${targets[@]}"; do
  if [[ "$item" == statefulset/kafka ]]; then
    count=$(fleet get sts kafka -o jsonpath='{.spec.replicas}')
    for (( i=count-1; i>=0; i-- )); do
      fleet patch sts kafka --type=merge -p "{\"spec\":{\"updateStrategy\":{\"rollingUpdate\":{\"partition\":$i}}}}"
      if (( i == count-1 )); then patch_meter "$item"; fi
      fleet rollout status "$item" --timeout=6m
      scripts/gke/isr.sh >/dev/null
    done
  else
    patch_meter "$item"
    fleet rollout status "$item" --timeout=6m
  fi
done
scripts/gke/session.sh restore-installed
trap - ERR
