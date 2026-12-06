#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
tag=${TAG:-$(git rev-parse --short=12 HEAD)}
kubectl kustomize k8s/overlays/gke --load-restrictor=LoadRestrictionsNone |
  python3 scripts/gke/render.py "$state" "$repo" "$bucket" "$tag"
