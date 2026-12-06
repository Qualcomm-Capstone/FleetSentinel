#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
config=$(fleet get cm fleet-config -o json)
settings=$(printf '%s' "$config" | python3 scripts/gke/isr.py)
for i in {1..24}; do
  broker=$(fleet get pods -l app=kafka -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name}{"\n"}{end}' | sed -n '1p')
  if [[ -n "$broker" ]] && fleet exec "$broker" -c kafka -- env KAFKA_OPTS= \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${settings%%$'\n'*}" \
      --describe --topic "${settings#*$'\n'}" > "$state/topics.txt" &&
      printf '%s' "$config" | python3 scripts/gke/isr.py "$state/topics.txt"; then
    cat "$state/topics.txt"
    exit 0
  fi
  sleep 3
done
echo "ISR did not recover" >&2
exit 1
