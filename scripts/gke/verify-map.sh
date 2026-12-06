#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
# Collect identities and container names only. Compare expected observers to the deployed Pods.
k get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' > "$state/node-names.txt"
k get pods -A -o jsonpath='{range .items[*]}{.metadata.namespace}{"\t"}{.metadata.name}{"\t"}{.spec.nodeName}{"\t"}{.metadata.uid}{"\t"}{.spec.containers[*].name}{"\t"}{.status.phase}{"\n"}{end}' > "$state/pod-names.txt"
python3 - "$state" <<'PY'
from pathlib import Path
import json, sys
root = Path(sys.argv[1])
rows = [line.split("\t") for line in (root / "pod-names.txt").read_text().splitlines()]
inventory = {
    "nodes": (root / "node-names.txt").read_text().splitlines(),
    "pods": [row[:3] for row in rows if row[0] in {"fleetsentinel", "observability", "kube-system"}],
    "receivers": [uid for ns, _, _, uid, containers, phase in rows
                  if ns == "fleetsentinel" and "tcp-flow" in containers.split() and phase == "Running"],
}
(root / "check-inventory.json").write_text(json.dumps(inventory))
PY
trap 'unlink "$state/check-inventory.json"' EXIT
python3 scripts/gke/verify-dashboard.py "$@"
