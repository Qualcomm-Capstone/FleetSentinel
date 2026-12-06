"""Offline regression tests for the GKE overlay and rollout guards."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import yaml
import check
import isr
import render
import sessions

ROOT = Path(__file__).resolve().parents[2]
OVERLAY = ROOT / "k8s/overlays/gke"
sys.path.insert(0, str(OVERLAY.parent / "flink-monitoring/validation"))
import run as campaign
import server


def build(directory):
    return subprocess.check_output(
        ["kubectl", "kustomize", str(directory), "--load-restrictor=LoadRestrictionsNone"], text=True)


class Release(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.root = Path(temp.name)
        cls.source = build(OVERLAY)
        render.render(cls.source, cls.root, "example.invalid/fleet", "gs://lab", "commit-123")
        cls.docs = list(yaml.safe_load_all((cls.root / "fleet.yaml").read_text()))
        cls.configs = {d["metadata"]["name"]: d["data"] for d in cls.docs if d["kind"] == "ConfigMap"}

    def test_overlays(self):
        for path in (OVERLAY / "monitoring", OVERLAY.parent / "flink-monitoring"):
            self.assertTrue(list(yaml.safe_load_all(build(path))))
        ports = json.loads((OVERLAY / "ports.json").read_text())
        observed = set()
        for obj in self.docs:
            if obj["kind"] not in ("Job", "Deployment", "StatefulSet"):
                continue
            template = obj["spec"]["template"]
            spec = template["spec"]
            for c in spec["containers"] + spec.get("initContainers", []):
                env = c.get("env", [])
                names = {v["name"] for v in env}
                self.assertEqual(len(names), len(env))
                for v in env:
                    ref = v.get("valueFrom", {}).get("configMapKeyRef")
                    if ref:
                        self.assertIn(ref["key"], self.configs[ref["name"]])
                if c["name"] in ("jobmanager", "taskmanager"):
                    self.assertEqual(names, {"FLINK_PROPERTIES", "ENABLE_BUILT_IN_PLUGINS"})
                if c["name"] == "tcp-flow":
                    app = template["metadata"]["labels"]["app"]
                    self.assertIn(app, ports)
                    observed.add(app)
                if c["name"] == "submit":
                    self.assertFalse(c.get("volumeMounts"))
                    self.assertIn("commit-123", c["image"])
                if c["name"] == "apply":
                    self.assertNotIn("--password", str(c["command"]))
        self.assertEqual(observed, set(ports))

    def test_reordered_base(self):
        base = next(d for d in yaml.safe_load_all((ROOT / "k8s/base/flink.yaml").read_text())
                    if d["metadata"]["name"] == "flink-jobmanager" and d["kind"] == "Deployment")
        containers = base["spec"]["template"]["spec"]["containers"]
        containers[0]["env"].reverse()
        containers.insert(0, {"name": "other", "image": "test"})
        (self.root / "base.yaml").write_text(yaml.safe_dump(base))
        (self.root / "patch.yaml").write_text((OVERLAY / "patches/jobmanager.yaml").read_text())
        (self.root / "kustomization.yaml").write_text("resources: [base.yaml]\npatches: [{path: patch.yaml}]\n")
        actual = yaml.safe_load(build(self.root))["spec"]["template"]["spec"]["containers"]
        jm = next(c for c in actual if c["name"] == "jobmanager")
        self.assertEqual({v["name"] for v in jm["env"]}, {"ENABLE_BUILT_IN_PLUGINS", "FLINK_PROPERTIES"})

    def test_jobs_and_isr(self):
        for name in ("topics", "schema", "submit"):
            doc = yaml.safe_load((self.root / f"{name}.yaml").read_text())
            self.assertIn("generateName", doc["metadata"])
            self.assertNotIn("name", doc["metadata"])
        config = self.configs["fleet-config"]
        rows = [f"Topic: {topic} Partition: {p} Leader: 0 Replicas: 0,1,2 Isr: 1,0,2"
                for topic, p in isr.expected(config)]
        self.assertTrue(isr.healthy(config, "\n".join(rows)))
        self.assertFalse(isr.healthy(config, "\n".join(rows[:-1])))
        self.assertFalse(isr.healthy(config, "\n".join(rows).replace("1,0,2", "1,0")))

    def test_restore_only_from_valid_locations(self):
        saved = {name: "gs://lab/savepoints/savepoint-" + cls for name, cls in check.JOBS.items()}
        path = self.root / "savepoints.json"
        path.write_text(json.dumps(saved))
        with patch.object(sessions, "state", self.root), patch.object(sessions, "path", path), \
                patch.object(sessions, "current", return_value=[]) as active, \
                patch.object(sessions, "rest", return_value={"taskmanagers": 2, "slots-available": 4}):
            out = io.StringIO()
            with redirect_stdout(out):
                sessions.submission("gs://lab", "submit.yaml", True)
            doc = yaml.safe_load(out.getvalue())
            self.assertEqual(doc["metadata"]["generateName"], "flink-restore-")
            for location in saved.values():
                self.assertIn(location, str(doc["spec"]))
            with self.assertRaises(ValueError):
                sessions.submission("gs://other", "submit.yaml", True)
            active.return_value = [{"state": "RUNNING"}]
            with self.assertRaises(SystemExit):
                sessions.submission("gs://lab", "submit.yaml", True)

    def test_checkpoint_verification(self):
        jobs = [{"name": n, "jid": n, "state": "RUNNING"} for n in check.JOBS]
        def get(route):
            if route == "jobs/overview":
                return {"jobs": jobs}
            return {"counts": {"completed": 2}, "latest": {
                "restored": {"is_savepoint": True, "external_path": "gs://lab/savepoints/ok/_metadata"},
                "completed": {"external_path": "gs://lab/flink/checkpoint", "latest_ack_timestamp": time.time()*1000}}}
        check.verify(get, "gs://lab", dict.fromkeys(check.JOBS, "gs://lab/savepoints/ok"), 1)
        with self.assertRaises(SystemExit):
            check.verify(get, "gs://lab", dict.fromkeys(check.JOBS, "gs://lab/savepoints/other"), 1)

    def test_failed_campaign_never_deletes(self):
        with patch.object(subprocess, "Popen") as popen, patch.object(campaign, "inject") as inject:
            proc = popen.return_value.__enter__.return_value
            proc.stdout = []
            proc.wait.return_value = 42
            self.assertEqual(campaign.run(["mock"], "restart", "600"), 42)
            inject.assert_not_called()
            proc.stdout = ["READY_FOR_RESTART\n"]
            proc.wait.return_value = 0
            self.assertEqual(campaign.run(["mock"], "restart", "600"), 0)
            inject.assert_called_once()

    def test_delay_expires_after_process_loss(self):
        marker = self.root / "delay"
        marker.touch()
        with patch.object(server, "DELAY", marker):
            self.assertTrue(server.delay_active())
            with patch.object(time, "time", return_value=marker.stat().st_mtime + 5):
                self.assertFalse(server.delay_active())


if __name__ == "__main__":
    unittest.main()
