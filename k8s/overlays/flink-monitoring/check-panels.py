"""Check deployed Grafana queries against the Prometheus data source over a completed run."""

import argparse
import json
import urllib.parse
import urllib.request
from pathlib import Path


def fetch(url):
    with urllib.request.urlopen(url, timeout=20) as response:
        return json.load(response)


def panels(items):
    for item in items:
        yield from panels(item.get("panels", []))
        if item["type"] != "row":
            yield item


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=Path)
    parser.add_argument("--grafana", default="http://localhost:13002")
    args = parser.parse_args()
    run = json.loads(args.run.read_text())
    prom = args.grafana + "/api/datasources/proxy/uid/prometheus/api/v1/"
    for uid in ("flink-overview", "flink-subtasks", "flink-validation"):
        board = fetch(args.grafana + "/api/dashboards/uid/" + uid)["dashboard"]
        for panel in panels(board["panels"]):
            for target in panel["targets"]:
                expr = (
                    target["expr"]
                    .replace("${job:regex}", ".*")
                    .replace("${task:regex}", ".*")
                    .replace("$__rate_interval", "25s")
                )
                params = {
                    "query": expr,
                    "start": run["started"],
                    "end": run["finished"] + 15,
                    "step": 5,
                }
                result = fetch(prom + "query_range?" + urllib.parse.urlencode(params))
                if result["status"] != "success" or not result["data"]["result"]:
                    raise RuntimeError(f"{uid}: {panel['title']} returned no series: {expr}")
                print(uid, panel["title"], len(result["data"]["result"]), sep="\t")


if __name__ == "__main__":
    main()
