"""Public deployment coordinates shared by local tools. No credentials here."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
CONFIG = json.loads((HERE / "lab.json").read_text())
REGION = CONFIG["region"]
ZONE = REGION + "-" + CONFIG["zoneSuffix"]
GRAFANA = CONFIG["grafana"]
FORWARDS = CONFIG["forwards"]


def local_port(service):
    return FORWARDS[service][1]


if __name__ == "__main__":
    if sys.argv[1] == "target":
        print(REGION, ZONE, CONFIG["cluster"], GRAFANA)
    elif sys.argv[1] == "forwards":
        for name, (ns, local, remote) in FORWARDS.items():
            print(f"{ns}/{name}/{local}:{remote}")
    else:
        raise SystemExit("Use target or forwards")
