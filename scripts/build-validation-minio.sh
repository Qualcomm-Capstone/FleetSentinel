#!/usr/bin/env bash
# Build the same MinIO release used by the repository, without third-party binaries.
set -euo pipefail
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
image='fleet-minio:RELEASE.2025-04-08T15-41-24Z'
revision='d0cada583fce88f60cb276ddfb06f5cb16820069'
if docker image inspect --format '{{.Id}}' "$image" >/dev/null 2>&1; then
  exit 0
fi
build_dir="$(mktemp -d "${TMPDIR:-/tmp}/fleet-minio-build.XXXXXX")"
trap 'rm -rf "$build_dir"' EXIT
git clone --depth 1 --branch RELEASE.2025-04-08T15-41-24Z https://github.com/minio/minio.git "$build_dir/source"
test "$(git -C "$build_dir/source" rev-parse HEAD)" = "$revision"
case "$(docker info --format '{{.Architecture}}')" in
  aarch64|arm64) target_arch=arm64 ;;
  x86_64|amd64) target_arch=amd64 ;;
  *) echo 'Unsupported Docker architecture' >&2; exit 1 ;;
esac
mkdir "$build_dir/context"
(cd "$build_dir/source" && GOOS=linux GOARCH="$target_arch" CGO_ENABLED=0 \
  go build -p 4 -trimpath -o "$build_dir/context/minio" .)
cp "$build_dir/source/LICENSE" "$build_dir/context/LICENSE"
docker build -f "$repo_root/infra/minio-validation.Dockerfile" -t "$image" "$build_dir/context"
