#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
context="$(mktemp -d /tmp/fleet-quality-build.XXXXXX)"
trap 'rm -rf "$context"' EXIT
# Explicit allowlist: never send the repository or .env files to Docker.
cp "$root/infra/live-quality-network.Dockerfile" "$context/Dockerfile"
cp "$root/exploration/tests/live_udp_proxy.py" "$context/live_udp_proxy.py"
docker build -t fleet-live-quality-network "$context"
