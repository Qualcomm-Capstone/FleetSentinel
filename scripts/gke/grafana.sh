#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
src=infra/observability/service-map
mkdir -p "$state"/{dashboards,plugins,provisioning/{datasources,dashboards,plugins,alerting}}
cp "$src/provider.yaml" "$state/provisioning/dashboards/"
cp k8s/overlays/flink-monitoring/{overview,subtasks,validation}.json "$state/dashboards/"
mkdir -p "$state/generated"
python3 -B "$src/dashboard.py" "$state/generated/fleet-map.json"
cp "$state/generated/datasources.yaml" "$state/provisioning/datasources/"
for file in fleet-map fleet-pod-logs; do
  mv "$state/generated/$file.json" "$state/dashboards/$file.json"
done
plugin=volkovlabs-echarts-panel
if [[ ! -s "$state/chart.zip" ]]; then
  curl -fLsS "https://grafana.com/api/plugins/$plugin/versions/7.2.2/download" -o "$state/chart.zip"
fi
echo "e32ecbf124aa8ed4366e4faff05799b19f204ddf6a9c1be2d85f5c34b3e32861  $state/chart.zip" | shasum -a 256 -c
unzip -qo "$state/chart.zip" -d "$state/plugins"
container=fleet-stream-grafana
image=grafana/grafana:12.2.0
revision=$(shasum -a 256 "$0" scripts/gke/lab.json | shasum -a 256 | cut -d' ' -f1)
password="$state/grafana-admin"
if [[ ! -s "$password" ]]; then
  (umask 077; openssl rand -hex 24 > "$password")
  # The parent directory is 0700. Grafana runs as an unprivileged UID in Docker.
  chmod 444 "$password"
fi
previous=
if docker container inspect -f '{{.Name}}' "$container" >/dev/null 2>&1; then
  [[ $(docker inspect -f '{{index .Config.Labels "fleet.lab"}}' "$container") == "$state" ]] || exit 1
  if [[ $(docker inspect -f '{{index .Config.Labels "fleet.revision"}}' "$container") == "$revision" ]]; then
    docker restart "$container"
    echo "http://127.0.0.1:$grafana_port/d/fleet-map/fleetsentinel-c2b7-service-map?kiosk&theme=light"
    exit
  fi
  # Keep the previous container, including its database, available for recovery.
  previous="$container-backup-$(date +%s)"
  docker image inspect "$image" -f '{{.Id}}' >/dev/null 2>&1 || docker pull "$image"
  docker stop "$container"
  docker rename "$container" "$previous"
fi
restore_previous() {
  trap - ERR
  if [[ -n "$previous" ]]; then
    if docker inspect -f '{{.Name}}' "$container" >/dev/null 2>&1; then
      docker stop "$container" || true
      docker rename "$container" "$container-failed-$(date +%s)"
    fi
    docker rename "$previous" "$container"
    docker start "$container"
  fi
  exit 1
}
trap restore_previous ERR
docker run -d --name "$container" --label "fleet.lab=$state" --label "fleet.revision=$revision" \
  -p "127.0.0.1:$grafana_port:3000" \
  -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
  -e GF_AUTH_DISABLE_LOGIN_FORM=true -e GF_USERS_DEFAULT_THEME=light \
  -e GF_ANALYTICS_REPORTING_ENABLED=false -e GF_ANALYTICS_CHECK_FOR_UPDATES=false \
  -e GF_PLUGINS_PREINSTALL_DISABLED=true -e GF_SECURITY_ADMIN_PASSWORD__FILE=/run/secrets/grafana-admin \
  -e GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/var/lib/fleet-dashboards/fleet-map.json \
  -v "$password:/run/secrets/grafana-admin:ro" \
  -v "$state/provisioning:/etc/grafana/provisioning:ro" \
  -v "$state/dashboards:/var/lib/fleet-dashboards:ro" \
  -v "$state/plugins/$plugin:/var/lib/grafana/plugins/$plugin:ro" "$image"

curl -fsS --retry 20 --retry-delay 2 --retry-connrefused "http://127.0.0.1:$grafana_port/api/health" >/dev/null
trap - ERR
echo "http://127.0.0.1:$grafana_port/d/fleet-map/fleetsentinel-c2b7-service-map?kiosk&theme=light"
