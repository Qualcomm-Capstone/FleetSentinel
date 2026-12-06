"""Validate provisioned Grafana sources and run the exact Business Charts PromQL."""
from pathlib import Path
import json
import sys
import time
import urllib.request as http
import urllib.error

from lab import GRAFANA

base = f"http://127.0.0.1:{GRAFANA}"
def call(path, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    req = http.Request(base + path, body, {"Content-Type": "application/json"})
    try:
        with http.urlopen(req, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        raise RuntimeError((exc.code, exc.read()[:480])) from exc

dashboards = {d["uid"]: d["url"] for d in call("/api/search?type=dash-db")}
print(dashboards)
assert {"fleet-map", "flink-overview", "flink-subtasks", "flink-validation"} <= dashboards.keys()
plugin = call("/api/plugins/volkovlabs-echarts-panel/settings")
print(plugin["id"], plugin["info"]["version"], plugin["signature"])
assert plugin["signature"] == "valid"
panel = call("/api/dashboards/uid/fleet-map")["dashboard"]["panels"][0]
if len(sys.argv) == 2:
    panel = json.loads(Path(sys.argv[1]).read_text())["panels"][0]
now = int(time.time()*1000)
queries = [dict(q, intervalMs=10000, maxDataPoints=100) for q in panel["targets"]]
response = call("/api/ds/query", {"from":str(now-900000),"to":str(now),"queries":queries})
series, pods, nodes, points = [], set(), set(), {}
for result in response["results"].values():
    assert not result.get("error"), result.get("error")
    for frame in result["frames"]:
        field = frame["schema"]["fields"][-1]
        labels = field["labels"]
        key = labels["signal"]
        values = frame["data"]["values"][-1]
        series.append({"fields": [{"type":"number", "labels":labels, "values":values}]})
        if key == "podInfo":
            pods.add((labels["exported_namespace"],labels["exported_pod"],labels.get("exported_node","")))
        if key == "nodeInfo":
            nodes.add(labels["exported_node"])
        points[key] = values[-1]
print("Grafana",len(nodes),"workers",len(pods),"pods",len(series),"series",sorted(points))
assert nodes and pods and abs(now/1000 - points["latest"]) < 35
assert {"nodeReady","cpuUsed","memUsed","ready","phase","restarts","jobBp","isr"} <= points.keys()
assert "fleet_tcp_last_activity_seconds" in next(q["expr"] for q in queries if q["refId"] == "D")
reporting = {f["labels"]["server_uid"] for row in series for f in row["fields"]
             if f["labels"]["signal"] == "observer" and abs(now/1000 - f["values"][-1]) < 20
             and f["labels"].get("container") == "tcp-flow"
             and f["labels"].get("namespace") == "fleetsentinel"}
assert reporting, "No fresh TCP observer samples"
print(len(reporting), "fresh receiver Pod UIDs")
state = Path("build/gke-lab")
(state/"map-frames.json").write_text(json.dumps(series))
# Compare all three namespaces to a fresh Kubernetes API inventory when requested.
if (state/"check-inventory.json").exists():
    expected = json.loads((state/"check-inventory.json").read_text())
    expected_receivers = set(expected["receivers"])
    assert reporting == expected_receivers, ("TCP observers", reporting ^ expected_receivers)
    actual = {tuple(row) for row in expected["pods"]}
    assert nodes == set(expected["nodes"]), nodes
    assert pods == actual, ("inventory mismatch", pods ^ actual)
    print("Matched Kubernetes names, namespaces and node assignments.")
if len(sys.argv) == 1:
    log_panel = call("/api/dashboards/uid/fleet-pod-logs")["dashboard"]["panels"][0]
    assert log_panel["datasource"]["uid"] == "loki"
    target = log_panel["targets"][0]
    target["expr"] = target["expr"].replace("${ns}", "fleetsentinel").replace("${pod}", "kafka-0")
    result = call("/api/ds/query", {"from":str(now-1800000),"to":str(now),"queries":[target]})
    assert not result["results"]["A"].get("error")
    print("Pod log query succeeded")
    assert "traces" in call("/api/datasources/proxy/uid/tempo/api/search") or \
        "metrics" in call("/api/datasources/proxy/uid/tempo/api/search")
