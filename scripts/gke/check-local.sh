#!/usr/bin/env bash
# No cloud, Docker daemon, kubeconfig or credentials needed.
set -euo pipefail
cd "$(dirname "$0")/../.."
for file in scripts/gke/*.sh k8s/overlays/flink-monitoring/validate.sh; do bash -n "$file"; done
python3 -B -m unittest discover -s scripts/gke -p 'test_*.py'
python3 -B - "$@" <<'PY'
from pathlib import Path
import subprocess
import sys
import tempfile
import yaml

source = Path("infra/observability/service-map")
with tempfile.TemporaryDirectory() as tmp:
    dashboard = Path(tmp) / "fleet-map.json"
    subprocess.run([sys.executable, "-B", source / "dashboard.py", dashboard], check=True)
    sources = yaml.safe_load((Path(tmp) / "datasources.yaml").read_text())["datasources"]
    assert {item["uid"] for item in sources} == {"prometheus", "loki", "tempo"}
    for fixture in sys.argv[1:] or [None]:
        cmd = ["node", source / "test.cjs", dashboard]
        subprocess.run(cmd + ([fixture] if fixture else []), check=True)
PY
