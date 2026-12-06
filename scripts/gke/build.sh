#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
guard
tag=${TAG:-$(git rev-parse --short=12 HEAD)}
[[ $tag =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ && $tag != latest ]] || exit 2
stage="$state/images"
mkdir -p "$stage"/{bridge,flink,validation,kafka} "$state/docker"
printf '{"credHelpers":{"%s-docker.pkg.dev":"gcloud"}}\n' "$region" > "$state/docker/config.json"
if [[ -x "$HOME/.docker/cli-plugins/docker-buildx" ]]; then
  mkdir -p "$state/docker/cli-plugins"
  ln -sf "$HOME/.docker/cli-plugins/docker-buildx" "$state/docker/cli-plugins/docker-buildx"
fi
socket=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
push() {
  DOCKER_HOST="$socket" docker --config "$state/docker" buildx build --builder default --platform linux/amd64 \
    --provenance=false --push -t "$repo/$1:$tag" "$stage/$1"
}
if [[ -z ${1:-} || $1 == bridge ]]; then
  mkdir -p "$stage/bridge"/{infra,exploration/{scripts,fleetsentinel_ingest/proto}}
  cp infra/mqtt-bridge.requirements.txt "$stage/bridge/infra/"
  printf '\nprometheus-client==0.23.1\nopentelemetry-sdk==1.46.1\nopentelemetry-exporter-otlp-proto-http==1.46.1\n' >> "$stage/bridge/infra/mqtt-bridge.requirements.txt"
  cp exploration/fleetsentinel_ingest/*.py "$stage/bridge/exploration/fleetsentinel_ingest/"
  cp exploration/fleetsentinel_ingest/proto/*.py "$stage/bridge/exploration/fleetsentinel_ingest/proto/"
  cp exploration/scripts/mqtt_ingest.py "$stage/bridge/exploration/scripts/"
  cp infra/mqtt-bridge.Dockerfile "$stage/bridge/Dockerfile"
  push bridge
fi
if [[ -z ${1:-} || $1 == kafka ]]; then
  jar="$stage/kafka/jmx.jar"
  if [[ -f infra/observability/jmx_prometheus_javaagent-1.6.0.jar ]]; then
    cp infra/observability/jmx_prometheus_javaagent-1.6.0.jar "$jar"
  else
    curl -fLsS https://repo.maven.apache.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.6.0/jmx_prometheus_javaagent-1.6.0.jar -o "$jar"
  fi
  echo "a95983fd96e865d2bcdf911cc500e7c82808c27ab9fd226bf96732b6c3d8c46e  $jar" | shasum -a 256 --check
  printf 'FROM apache/kafka:4.0.0\nCOPY jmx.jar /opt/jmx.jar\n' > "$stage/kafka/Dockerfile"
  push kafka
fi
if [[ -z ${1:-} || $1 == validation ]]; then
  cp k8s/overlays/flink-monitoring/validation/{Dockerfile,requirements.txt,server.py,campaign.py} exploration/fleetsentinel_ingest/proto/ingest_pb2.py "$stage/validation/"
  push validation
fi
if [[ -z ${1:-} || $1 == flink ]]; then
  ./gradlew :flink-pipeline:shadowJar
  cp k8s/overlays/flink-monitoring/Dockerfile flink-pipeline/build/libs/flink-pipeline-0.1.0.jar "$stage/flink/"
  push flink
fi
