#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
guard
if ! gc container clusters describe "$name" --zone="$zone" >/dev/null 2>&1; then
  gc container clusters create "$name" --zone="$zone" --num-nodes=4 --machine-type=e2-highmem-2 \
    --disk-type=pd-balanced --disk-size=30 --image-type=COS_CONTAINERD \
    --network="$name" --subnetwork="$name" --enable-ip-alias --cluster-secondary-range-name=pods --services-secondary-range-name=services \
    --workload-pool="$project.svc.id.goog" --service-account="$node_account" --scopes=cloud-platform \
    --release-channel=regular --max-surge-upgrade=0 --max-unavailable-upgrade=1 \
    --logging=SYSTEM --monitoring=SYSTEM --no-enable-managed-prometheus --no-enable-basic-auth --no-issue-client-certificate \
    --labels=purpose=fleet-stream-lab
elif [[ $(gc container clusters describe "$name" --zone="$zone" --format='value(currentNodeCount)') != 4 ]]; then
  gc container clusters resize "$name" --node-pool=default-pool --num-nodes=4 --zone="$zone"
fi
gc container clusters get-credentials "$name" --zone="$zone"
number=$(gc projects describe "$project" --format='value(projectNumber)')
gc storage buckets add-iam-policy-binding "$bucket" --member="principal://iam.googleapis.com/projects/$number/locations/global/workloadIdentityPools/$project.svc.id.goog/subject/ns/fleetsentinel/sa/flink" --role=roles/storage.objectUser >/dev/null
k wait --for=condition=Ready nodes --all --timeout=5m
k get nodes -o custom-columns=NODE:.metadata.name,CPU:.status.allocatable.cpu,MEM:.status.allocatable.memory
