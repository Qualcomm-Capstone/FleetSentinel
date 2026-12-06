#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
guard
scripts/gke/render.sh
source scripts/gke/release.sh
check_images
scripts/gke/rotate-certs.sh check
preflight
scripts/gke/session.sh verify
set -E
scripts/gke/session.sh stop
trap 'echo "Upgrade incomplete. Keep savepoints.json, check active jobs and resume with session.sh restore-only once the release is ready." >&2' ERR
install_release upgrade
scripts/gke/session.sh restore-only
trap - ERR
