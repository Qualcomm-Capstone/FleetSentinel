#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
root=$PWD
state="$root/build/gke-lab"
mkdir -p "$state"
chmod 700 "$state"
if [[ ! -s "$state/trial-target" ]]; then
  echo 'Missing build/gke-lab/trial-target. See scripts/gke/OPERATIONS.md.' >&2
  exit 1
fi
read -r project account billing cutoff < "$state/trial-target"
[[ $project =~ ^[a-z][a-z0-9-]+$ && $cutoff =~ ^[0-9]{8}$ && -n $account && -n $billing ]]
read -r region zone name grafana_port < <(python3 scripts/gke/lab.py target)
repo="$region-docker.pkg.dev/$project/$name"
bucket="gs://$project-fleet-checkpoints"
node_account="$name@$project.iam.gserviceaccount.com"
export KUBECONFIG="$state/kubeconfig"
context="gke_${project}_${zone}_${name}"
gc() { gcloud --quiet --project="$project" --account="$account" "$@"; }
k() { kubectl --context="$context" "$@"; }
fleet() { k -n fleetsentinel "$@"; }
obs() { k -n observability "$@"; }
guard() {
  [[ $(gcloud auth list --filter=status:ACTIVE --format='value(account)') == "$account" ]]
  [[ $(gcloud config get-value project 2>/dev/null) == "$project" ]]
  [[ $(gc billing projects describe "$project" --format='value(billingAccountName)') == "billingAccounts/$billing" ]]
  [[ $(date -u +%Y%m%d) < "$cutoff" ]] || { echo 'Trial window ended' >&2; exit 1; }
}
