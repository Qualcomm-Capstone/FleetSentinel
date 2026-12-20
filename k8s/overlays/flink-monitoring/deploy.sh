#!/usr/bin/env bash
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$dir/../../.." && pwd)
name=fleetsentinel-observe
kind_bin=${KIND_BIN:-kind}
config=${FLEET_KUBECONFIG:-"$HOME/.kube/fleetsentinel-observe.yaml"}
mkdir -p "$(dirname "$config")"
k=(kubectl --kubeconfig "$config" --context "kind-$name")
if ! "$kind_bin" get clusters | grep -Fxq "$name"; then
  "$kind_bin" create cluster --name "$name" --image kindest/node:v1.34.0 --kubeconfig "$config" --wait 2m
else
  "$kind_bin" export kubeconfig --name "$name" --kubeconfig "$config"
fi
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
(cd "$root" && ./flink-pipeline/gradlew -p flink-pipeline shadowJar)
cp "$root"/flink-pipeline/build/libs/flink-pipeline-0.1.0.jar "$stage/"
docker build -t fleetsentinel/flink-observe:local -f "$dir/Dockerfile" "$stage"
mkdir "$stage/validation"
cp "$dir"/validation/{requirements.txt,server.py,campaign.py,Dockerfile} "$root/edge/fleetsentinel_ingest/proto/ingest_pb2.py" "$stage/validation/"
docker build -t fleetsentinel/flink-validation:local "$stage/validation"
"$kind_bin" load docker-image --name "$name" fleetsentinel/flink-observe:local fleetsentinel/flink-validation:local
helm upgrade --install fleet "${FLEET_HELM_CHART:-prometheus-community/kube-prometheus-stack}" --version 88.5.2 \
  --namespace monitoring --create-namespace --kubeconfig "$config" --kube-context "kind-$name" -f "$dir/values.yaml"
"${k[@]}" apply -f "$root/k8s/base/namespace.yaml"
if ! "${k[@]}" -n fleetsentinel get secret fleet-secrets >/dev/null 2>&1; then
  openssl rand -hex 24 | tr -d '\n' | "${k[@]}" -n fleetsentinel create secret generic fleet-secrets \
    --from-literal=CLICKHOUSE_USER=fleet --from-file=CLICKHOUSE_PASSWORD=/dev/stdin \
    --from-literal=MINIO_ACCESS_KEY=unused --from-literal=MINIO_SECRET_KEY=unused
fi
kubectl kustomize "$dir" --load-restrictor=LoadRestrictionsNone | "${k[@]}" apply -f -
"${k[@]}" -n fleetsentinel wait --for=condition=complete job/clickhouse-schema job/kafka-topics job/flink-submit-pipelines --timeout=10m
"${k[@]}" -n monitoring rollout status deployment/fleet-grafana --timeout=5m

