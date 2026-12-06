"""Save both Flink jobs before pausing the node pool. No credentials in restore files."""
import json
from pathlib import Path
import re
import sys
import time
from urllib.request import Request, urlopen

import yaml
from check import JOBS as jobs, verify

state = Path("build/gke-lab")
path = state / "savepoints.json"
port = 18082


def rest(route, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(f"http://127.0.0.1:{port}/" + route, data, method=method,
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=10) as resp:
        return json.loads(resp.read() or b"{}")


def current():
    return [j for j in rest("jobs/overview")["jobs"]
            if j["state"] not in ("FINISHED", "CANCELED", "FAILED")]


def save(bucket, stop):
    running = current()
    if len(running) != 2 or {j["name"] for j in running if j["state"] == "RUNNING"} != set(jobs):
        raise SystemExit("Expected exactly two active, running FleetSentinel jobs")
    saved = {}
    for job in running:
        url = "jobs/" + job["jid"] + "/savepoints"
        request = rest(url, "POST", {"target-directory": bucket + "/savepoints", "cancel-job": False})
        for _ in range(120):
            status = rest(url + "/" + request["request-id"])
            if status["status"]["id"] == "COMPLETED":
                location = status["operation"].get("location")
                if not location or not location.startswith(bucket + "/savepoints/"):
                    raise SystemExit(f"Savepoint failed for {job['name']}. Keeping nodes up.")
                saved[job["name"]] = location
                print(job["name"], location, flush=True)
                break
            time.sleep(2)
        else:
            raise SystemExit("Savepoint timed out. Keeping nodes up.")
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(saved, indent=2))
    temp.replace(path)
    if stop:
        for job in running:
            rest("jobs/" + job["jid"] + "?mode=cancel", "PATCH")
        for _ in range(90):
            if not current():
                return
            time.sleep(1)
        raise SystemExit("Jobs still active. Keeping nodes up.")


def submission(bucket, manifest, restore):
    if current():
        raise SystemExit("Refusing a duplicate submission")
    job = yaml.safe_load((state / manifest).read_text())
    for attempt in range(90):
        overview = rest("overview")
        if overview["taskmanagers"] >= 2 and overview["slots-available"] >= 4:
            break
        time.sleep(2)
    else:
        raise SystemExit("Waiting for both TaskManagers and four available slots timed out")
    if current():
        raise SystemExit("Another submission is active")
    if restore:
        saved = json.loads(path.read_text())
        job["metadata"]["generateName"] = "flink-restore-"
        commands = []
        for name, pipeline in jobs.items():
            location = saved[name].rstrip("/")
            if not re.fullmatch(re.escape(bucket) + r"/savepoints/savepoint-[a-zA-Z0-9_-]+", location):
                raise ValueError("Unexpected restore location")
            commands.append(f"flink run -d -p 2 -s {location} -m flink-jobmanager:8081 "
                            f"-c io.fleetsentinel.pipeline.{pipeline}Pipeline /jobs/flink-pipeline.jar")
        submit, = [c for c in job["spec"]["template"]["spec"]["containers"] if c["name"] == "submit"]
        submit["command"] = ["/bin/sh", "-ec", "\n".join(commands)]
    print(yaml.safe_dump(job))


if __name__ == "__main__":
    mode, bucket, port, manifest = sys.argv[1:]
    if mode in ("restore", "restore-only", "restore-installed", "start"):
        submission(bucket, manifest, mode != "start")
    elif mode in ("save", "stop"):
        save(bucket, mode == "stop")
    elif mode in ("verify", "verify-restore"):
        verify(rest, bucket, json.loads(path.read_text()) if mode == "verify-restore" else None)
    else:
        raise SystemExit("Unknown session action")
