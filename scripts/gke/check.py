"""Verify both running jobs and their latest GCS checkpoints."""
import json
import sys
import time
from urllib.request import urlopen

from lab import local_port

JOBS = {"fleetsentinel-alerts": "Alert", "fleetsentinel-storage": "Storage"}


def verify(get, bucket, saved=None, attempts=60):
    for _ in range(attempts):
        active = [j for j in get("jobs/overview")["jobs"]
                  if j["state"] not in ("FINISHED", "FAILED", "CANCELED")]
        if len(active) == len(JOBS) and {j["name"] for j in active if j["state"] == "RUNNING"} == set(JOBS):
            for job in active:
                stats = get(f"jobs/{job['jid']}/checkpoints")
                latest = stats["latest"]
                if saved is not None:
                    restored = latest.get("restored") or {}
                    if not restored.get("is_savepoint") or (restored.get("external_path") or "").rstrip("/").removesuffix("/_metadata") != saved[job["name"]].rstrip("/"):
                        raise SystemExit(f"Unexpected restore point for {job['name']}")
                completed = latest.get("completed") or {}
                age = time.time() * 1000 - completed.get("latest_ack_timestamp", 0)
                if (stats["counts"]["completed"] < 2 or not -5000 <= age < 60000 or
                        not (completed.get("external_path") or "").startswith(bucket + "/flink/")):
                    break
            else:
                print("Both Flink jobs running with recent GCS checkpoints")
                return
        time.sleep(3)
    raise SystemExit("Expected exactly two running jobs with recent GCS checkpoints")


def get(path):
    with urlopen(f"http://127.0.0.1:{local_port('flink-jobmanager')}/{path}", timeout=5) as response:
        return json.load(response)


if __name__ == "__main__":
    verify(get, sys.argv[1])
