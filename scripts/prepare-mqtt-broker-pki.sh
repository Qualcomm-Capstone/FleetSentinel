#!/usr/bin/env bash
set -euo pipefail

source_pki=${1:?source MQTT PKI directory is required}
broker_pki=${2:?broker TLS directory is required}
# Restrict the host directory and mount only the broker's certificate and key.
install -d -m 0700 "$broker_pki"
chmod 0700 "$broker_pki"
for name in ca.crt server.crt server.key; do
  install -m 0644 "$source_pki/$name" "$broker_pki/$name"
done
