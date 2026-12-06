#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
guard
gc services enable compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com iam.googleapis.com cloudresourcemanager.googleapis.com
if ! gc artifacts repositories describe "$name" --location="$region" >/dev/null 2>&1; then
  gc artifacts repositories create "$name" --repository-format=docker --location="$region"
fi
if ! gc iam service-accounts describe "$node_account" >/dev/null 2>&1; then
  gc iam service-accounts create "$name" --display-name='FleetSentinel GKE worker'
fi
gc projects add-iam-policy-binding "$project" --member="serviceAccount:$node_account" --role=roles/container.defaultNodeServiceAccount --condition=None >/dev/null
gc artifacts repositories add-iam-policy-binding "$name" --location="$region" --member="serviceAccount:$node_account" --role=roles/artifactregistry.reader >/dev/null
if ! gc storage buckets describe "$bucket" >/dev/null 2>&1; then
  gc storage buckets create "$bucket" --location="$region" --uniform-bucket-level-access --public-access-prevention --soft-delete-duration=0s
fi
if ! gc compute networks describe "$name" >/dev/null 2>&1; then
  gc compute networks create "$name" --subnet-mode=custom
fi
if ! gc compute networks subnets describe "$name" --region="$region" >/dev/null 2>&1; then
  gc compute networks subnets create "$name" --network="$name" --region="$region" --range=10.61.0.0/24 --secondary-range=pods=10.62.0.0/18,services=10.63.0.0/22 --enable-private-ip-google-access
fi
