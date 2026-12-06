"""Supervise one validation run. Only a live producer may request disruption."""
import json
import subprocess
import sys


def inject(kube, process):
    data = subprocess.check_output(kube + [
        "get", "pods", "-l", "app=flink,component=taskmanager", "-o", "json"])
    pods = [p for p in json.loads(data)["items"] if not p["metadata"].get("deletionTimestamp")
            and any(c["type"] == "Ready" and c["status"] == "True"
                    for c in p["status"].get("conditions", []))]
    if len(pods) != 2 or process.poll() is not None:
        raise RuntimeError("Refusing disruption without a live campaign and two ready TaskManagers")
    subprocess.run(kube + ["delete", "pod", pods[0]["metadata"]["name"], "--wait=false"],
                   check=True, stdout=sys.stderr)


def run(kube, mode, rate):
    args = kube + ["exec", "deploy/flink-validation", "-c", "validation", "--",
                   "python", "campaign.py", mode, "--rate", rate]
    if mode == "restart":
        args.append("--signal-restart")
    with subprocess.Popen(args, text=True, stdout=subprocess.PIPE) as process:
        injected = False
        try:
            for line in process.stdout:
                if mode == "restart" and line.strip() == "READY_FOR_RESTART":
                    if injected:
                        raise RuntimeError("Duplicate restart signal")
                    inject(kube, process)
                    injected = True
                else:
                    print(line, end="", flush=True)
            status = process.wait()
            if mode == "restart" and not injected and not status:
                raise RuntimeError("No restart signal")
            return status
        finally:
            if process.poll() is None:
                process.terminate()


if __name__ == "__main__":
    raise SystemExit(run(sys.argv[3:], sys.argv[1], sys.argv[2]))
