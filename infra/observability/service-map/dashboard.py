"""Compile the Grafana panel from local JS and standalone SVG assets."""
import base64
import json
from pathlib import Path
import sys

import yaml

from queries import DS, targets_for

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
MODULES = ("metrics", "inventory", "graph", "layout", "overview", "focus", "nodes", "interactions", "renderer", "panel")
ASSETS = ("broker", "bridge", "records", "storage", "clickhouse", "alloy", "mimir", "loki", "tempo", "kafkaDark")


def icons():
    return {name: "data:image/svg+xml;base64," + base64.b64encode(
        (HERE / "assets" / f"{name}.svg").read_bytes()).decode() for name in ASSETS}


def datasources():
    lab = json.loads((ROOT / "scripts/gke/lab.json").read_text())
    source = (HERE / "datasources.yaml").read_text()
    for service, (_, port, _) in lab["forwards"].items():
        source = source.replace(service.upper() + "_PORT", str(port))
    return source


def dashboard():
    lab = json.loads((ROOT / "scripts/gke/lab.json").read_text())
    ports = json.loads((ROOT / "k8s/overlays/gke/ports.json").read_text())
    settings = yaml.safe_load((ROOT / "k8s/base/configmap.yaml").read_text())
    targets = targets_for(settings["data"])
    config = dict(zone=lab["region"] + "-" + lab["zoneSuffix"],
                  namespace=settings["metadata"]["namespace"],
                  rpcPort=str(ports["flink"][0]), insertPort=str(ports["flink-validation"][0]))
    modules = [(HERE / "src" / f"{name}.js").read_text() for name in MODULES]
    code = "\n".join([f"const icons = {json.dumps(icons())};", f"const config = {json.dumps(config)};",
                      *modules, "return serviceMap(context, config, icons);"])
    panel = dict(id=1, type="volkovlabs-echarts-panel", pluginVersion="7.2.2", title="",
                 transparent=True, gridPos=dict(x=0,y=0,w=24,h=23), datasource=DS, targets=targets,
                 maxDataPoints=100, interval="5s", options=dict(renderer="canvas", map="none",
                 editorMode="code", themeEditor={"name":"default","config":"{}"}, getOption=code))
    return dict(uid="fleet-map", title="FleetSentinel · Service map", schemaVersion=39, version=3,
                editable=False, tags=["FleetSentinel","GKE"], timezone="browser", refresh="10s",
                time={"from":"now-15m","to":"now"}, panels=[panel])


def logs_dashboard():
    # Accessible with the same Viewer role, including when Explore is disabled.
    source = {"type": "loki", "uid": "loki"}
    variables = [dict(name=name, type="textbox", hide=2, query="", current=dict(value="",text=""))
                 for name in ("ns","pod")]
    panel = dict(id=1, type="logs", title="${ns} / ${pod}", datasource=source,
                 gridPos=dict(x=0,y=0,w=24,h=22),
                 options=dict(showTime=True,wrapLogMessage=True,sortOrder="Descending",enableLogDetails=True),
                 targets=[dict(refId="A",datasource=source,queryType="range",editorMode="code",
                               expr='{namespace="${ns}",pod="${pod}"}',maxLines=500)])
    return dict(uid="fleet-pod-logs",title="Pod logs",version=1,schemaVersion=39,editable=False,
                time={"from":"now-30m","to":"now"},refresh="10s",templating={"list":variables},
                links=[dict(type="link",title="← Kubernetes topology",
                            url="/d/fleet-map/fleetsentinel-c2b7-service-map?kiosk&theme=light")],
                panels=[panel])


if __name__ == "__main__":
    output = Path(sys.argv[1])
    output.with_name("datasources.yaml").write_text(datasources())
    output.write_text(json.dumps(dashboard(), ensure_ascii=False, indent=2))
    output.with_name("fleet-pod-logs.json").write_text(
        json.dumps(logs_dashboard(), ensure_ascii=False, indent=2))
