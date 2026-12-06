# Shared by bootstrap and upgrade. Requires common.sh.
check_images() {
  local image tag=${TAG:-$(git rev-parse --short=12 HEAD)}
  for image in flink validation kafka bridge; do
    gc artifacts docker images describe "$repo/$image:$tag" --format='value(image_summary.digest)' >/dev/null
  done
}

preflight() {
  local phase
  for phase in core ingress kafka-0; do
    k apply --dry-run=server -f "$state/$phase.yaml" >/dev/null
  done
  for phase in topics schema submit; do
    k create --dry-run=server -f "$state/$phase.yaml" >/dev/null
  done
}

roll_kafka() {
  local index count
  read -r count < "$state/kafka-replicas"
  for (( index=count-1; index>=0; index-- )); do
    k apply -f "$state/kafka-$index.yaml"
    fleet rollout status sts/kafka --timeout=6m
    fleet wait --for=condition=Ready "pod/kafka-$index" --timeout=3m
    scripts/gke/isr.sh >/dev/null
  done
}

install_release() {
  local phase job item
  k apply -f "$state/core.yaml"
  if [[ "$1" == bootstrap ]]; then
    k apply -f "$state/kafka-0.yaml"
  else
    roll_kafka
  fi
  for phase in topics schema; do
    job=$(k create -f "$state/$phase.yaml" -o name)
    fleet wait --for=condition=complete "$job" --timeout=9m
  done
  scripts/gke/isr.sh
  k apply -f "$state/ingress.yaml"
  for item in sts/kafka sts/clickhouse sts/mqtt deploy/mqtt-bridge deploy/flink-validation deploy/flink-jobmanager deploy/flink-taskmanager; do
    fleet rollout status "$item" --timeout=6m
  done
}
