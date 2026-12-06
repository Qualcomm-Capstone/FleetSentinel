#!/usr/bin/env bash
# New installations only. All replacements go through the savepoint path.
source "$(dirname "$0")/common.sh"
guard
existing=$(fleet get deploy flink-jobmanager --ignore-not-found -o name)
if [[ -n "$existing" ]]; then
  echo 'Existing JobManager. Use upgrade.sh or session.sh restore-only.' >&2
  exit 1
fi
scripts/gke/render.sh
source scripts/gke/release.sh
check_images
k apply -f k8s/base/namespace.yaml
umask 077
secret=$(fleet get secret fleet-secrets --ignore-not-found -o name)
if [[ -z "$secret" ]]; then
  openssl rand -hex 24 | tr -d '\n' | fleet create secret generic fleet-secrets \
    --from-literal=CLICKHOUSE_USER=fleet_lab --from-file=CLICKHOUSE_PASSWORD=/dev/stdin
fi
scripts/gke/rotate-certs.sh bootstrap
preflight
install_release bootstrap
scripts/gke/session.sh start
