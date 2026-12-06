#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
guard
datapath=$(gc container clusters describe "$name" --zone="$zone" \
  --format='value(networkPolicy.enabled,networkConfig.datapathProvider)')
if [[ ! "$datapath" =~ (True|true|ADVANCED_DATAPATH) ]]; then
  echo 'Warning: GKE did not report NetworkPolicy enforcement. Namespace isolation is unverified.' >&2
fi
k create namespace observability --dry-run=client -o yaml | k apply -f -
python3 -c 'import json;print(json.dumps(json.load(open("k8s/overlays/flink-monitoring/rules.yaml"))["spec"]))' > "$state/flink.yaml"
obs create configmap flink-rules --from-file="$state/flink.yaml" --dry-run=client -o yaml | k apply -f -
k apply -k k8s/overlays/gke/monitoring
# System Pod metadata only. Alloy does not read system logs or scrape system Pod endpoints.
k -n kube-system create rolebinding fleet-lab-system-pods --clusterrole=fleet-lab-observe \
  --serviceaccount=observability:kube-state-metrics --dry-run=client -o yaml | k apply -f -
for ns in observability fleetsentinel; do
  k -n "$ns" create rolebinding fleet-lab-observe --clusterrole=fleet-lab-observe \
    --serviceaccount=observability:alloy --serviceaccount=observability:kube-state-metrics --dry-run=client -o yaml | k apply -f -
  k -n "$ns" create rolebinding fleet-lab-logs --clusterrole=fleet-lab-logs --serviceaccount=observability:alloy --dry-run=client -o yaml | k apply -f -
done
for item in ds/alloy deploy/kube-state-metrics sts/loki sts/tempo sts/mimir; do
  obs rollout status "$item" --timeout=4m
done
