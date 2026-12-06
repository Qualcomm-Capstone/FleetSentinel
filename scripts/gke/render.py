"""Render deployment phases without replaying completed Kubernetes Jobs."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import re
import sys

import yaml

JOBS = {"flink-submit-pipelines": "submit", "kafka-topics": "topics", "clickhouse-schema": "schema"}


def render(source, root, repo, bucket, tag):
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}", tag) or tag == "latest":
        raise ValueError("Use a versioned image tag")
    for key, value in (("LAB_REPO", repo), ("LAB_BUCKET", bucket), ("LAB_TAG", tag)):
        source = source.replace(key, value)
    docs = list(yaml.safe_load_all(source))
    configs = {d["metadata"]["name"]: d["data"] for d in docs if d["kind"] == "ConfigMap"}
    phases = {"core": [], "ingress": []}
    for obj in docs:
        kind, name = obj["kind"], obj["metadata"]["name"]
        if kind == "Job":
            phase = JOBS[name]
            obj["metadata"].pop("name")
            obj["metadata"]["generateName"] = name + "-"
            obj["spec"].update(ttlSecondsAfterFinished=86400)
            phases[phase] = [obj]
            continue
        if kind in ("Deployment", "StatefulSet"):
            template = obj["spec"]["template"]
            containers = template["spec"]["containers"]
            main, = [c for c in containers if c["name"] != "tcp-flow"]
            annotations = template["metadata"].setdefault("annotations", {})
            annotations["kubectl.kubernetes.io/default-container"] = main["name"]
            # Environment variables are read only at container start.
            refs = [v["valueFrom"]["configMapKeyRef"] for v in main.get("env", [])
                    if "configMapKeyRef" in v.get("valueFrom", {})]
            if refs:
                settings = {r["key"]: configs[r["name"]][r["key"]] for r in refs}
                digest = hashlib.sha256(json.dumps(settings, sort_keys=True).encode()).hexdigest()
                annotations["fleet.io/config-sha256"] = digest
            meter = next((c for c in containers if c["name"] == "tcp-flow"), None)
            if meter:
                volumes = [v for v in template["spec"]["volumes"] if v["name"] == "tcp-observer"]
                phases["observer-" + name] = [{"spec": {"template": {
                    "metadata": {"annotations": {"kubectl.kubernetes.io/default-container": main["name"]},
                                 "labels": {"fleet.io/observer": "true"}},
                    "spec": {"containers": [meter], "volumes": volumes}}}}]
            if name == "kafka":
                for index in range(obj["spec"]["replicas"]):
                    step = deepcopy(obj)
                    step["spec"]["updateStrategy"] = {
                        "type": "RollingUpdate", "rollingUpdate": {"partition": index}}
                    phases[f"kafka-{index}"] = [step]
                continue
        if kind == "ConfigMap" and name.startswith("tcp-observer-"):
            phases["observer-config"] = [obj]
        phase = "ingress" if name in ("mqtt", "mqtt-bridge") else "core"
        phases[phase].append(obj)
    if not set(JOBS.values()) <= phases.keys():
        raise ValueError("Missing a required job")
    for name, group in phases.items():
        (root / f"{name}.yaml").write_text(yaml.safe_dump_all(group, sort_keys=False))
    (root / "fleet.yaml").write_text(yaml.safe_dump_all(docs, sort_keys=False))
    (root / "kafka-replicas").write_text(str(sum(k.startswith("kafka-") for k in phases)) + "\n")


if __name__ == "__main__":
    render(sys.stdin.read(), Path(sys.argv[1]), *sys.argv[2:])
