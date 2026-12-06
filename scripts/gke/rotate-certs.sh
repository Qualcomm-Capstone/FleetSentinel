#!/usr/bin/env bash
# Renew lab leaf certificates under the same CA. A CA change is explicit.
source "$(dirname "$0")/common.sh"
guard
umask 077
mode=${1:-check}
dir="$state/pki"
verify_files() {
  local id
  for id in ca server bridge vehicle-0001; do
    openssl x509 -in "$1/$id.crt" -noout -checkend "$2" >/dev/null || {
      echo "$id expires in less than $2 seconds. Renew before deploying." >&2
      return 1
    }
    openssl verify -CAfile "$1/ca.crt" "$1/$id.crt" >/dev/null
    cmp -s <(openssl x509 -in "$1/$id.crt" -noout -pubkey) \
      <(openssl pkey -in "$1/$id.key" -pubout) || return 1
  done
}
check_cluster() {
  local id cert remote local_fp
  for id in server bridge; do
    for cert in ca "$id"; do
      remote=$(fleet get secret "mqtt-$id-pki" -o "go-template={{index .data \"$cert.crt\" | base64decode}}" |
        openssl x509 -noout -fingerprint -sha256)
      local_fp=$(openssl x509 -in "$1/$cert.crt" -noout -fingerprint -sha256)
      [[ "$remote" == "$local_fp" ]] || { echo "Mismatched $id PKI. Recover matching files first." >&2; return 1; }
    done
  done
}
publish() {
  local id=$1 src=$2
  fleet create secret generic "mqtt-$id-pki" --from-file="$src/ca.crt" \
    --from-file="$src/$id.crt" --from-file="$src/$id.key" --dry-run=client -o json |
    fleet apply --server-side --field-manager=fleet-pki -f -
}
restart_clients() {
  for item in sts/mqtt deploy/mqtt-bridge; do
    fleet rollout restart "$item"
    fleet rollout status "$item" --timeout=5m
  done
}
case "$mode" in
  check)
    check_cluster "$dir"
    verify_files "$dir" 86400
    openssl x509 -in "$dir/server.crt" -noout -enddate
    exit ;;
  bootstrap)
    if [[ ! -d "$dir" ]]; then
      for id in server bridge; do
        existing=$(fleet get secret "mqtt-$id-pki" --ignore-not-found -o name)
        [[ -z "$existing" ]] || { echo 'Recover matching PKI first' >&2; exit 1; }
      done
      bash scripts/gen-mqtt-certs.sh "$dir" vehicle-0001
    fi
    verify_files "$dir" 86400
    for id in server bridge; do
      existing=$(fleet get secret "mqtt-$id-pki" --ignore-not-found -o name)
      if [[ -z "$existing" ]]; then publish "$id" "$dir"; fi
    done
    check_cluster "$dir"
    exit ;;
  rotate|rotate-ca) ;;
  *) echo 'Use check, bootstrap, rotate or rotate-ca' >&2; exit 2 ;;
esac

check_cluster "$dir"
archive=$(mktemp -d "$state/rotation.XXXXXX")
new="$archive/new"
if [[ "$mode" == rotate-ca ]]; then
  bash scripts/gen-mqtt-certs.sh "$new" vehicle-0001
else
  openssl x509 -in "$dir/ca.crt" -noout -checkend 604900 >/dev/null || {
    echo 'The CA needs renewal. Coordinate device trust before using rotate-ca.' >&2; exit 1
  }
  mkdir -m 700 "$new"
  cp "$dir"/ca.{key,crt} "$new/"
  for id in server bridge vehicle-0001; do
    ext=client
    if [[ "$id" == server ]]; then ext=server; fi
    openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$id" \
      -keyout "$new/$id.key" -out "$new/$id.csr" 2>/dev/null
    openssl x509 -req -in "$new/$id.csr" -CA "$new/ca.crt" -CAkey "$new/ca.key" \
      -set_serial "0x$(openssl rand -hex 16)" -days 7 -extfile "infra/mqtt/$ext.ext" -out "$new/$id.crt"
  done
fi
verify_files "$new" 86400
rollback() {
  trap - ERR INT TERM
  echo "Rotation incomplete. Restoring previous certificates. Staging area: $archive" >&2
  if [[ -d "$archive/previous" && ! -d "$dir" ]]; then mv "$archive/previous" "$dir"; fi
  publish server "$dir"
  publish bridge "$dir"
  restart_clients
  exit 1
}
set -E
trap rollback ERR INT TERM
publish server "$new"
publish bridge "$new"
check_cluster "$new"
restart_clients
mv "$dir" "$archive/previous"
mv "$new" "$dir"
trap - ERR INT TERM
echo "Previous PKI retained under $archive/previous. Install the renewed vehicle certificate on the Pi."
