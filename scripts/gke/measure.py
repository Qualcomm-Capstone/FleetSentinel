"""Join validation windows to scraped samples. Run 20s after each campaign."""
from pathlib import Path
import json
from urllib.parse import urlencode
from urllib.request import urlopen
import math
from lab import local_port
import sys

def samples(expr, start, end):
    params = urlencode(dict(query=expr, start=int(start), end=int(end), step=5))
    with urlopen(f"http://127.0.0.1:{local_port('mimir')}/prometheus/api/v1/query_range?" + params, timeout=12) as r:
        rows = json.load(r)["data"]["result"]
    return [float(v) for row in rows for _, v in row["values"] if math.isfinite(float(v))]

def measure(file):
    run = json.loads(file.read_text())
    output = {k:run[k] for k in ("scenario","targetBackgroundRate","stored","passed","detectionP95Ms",
                                  "missing","duplicate","unexpected","maxScheduleLagMs")}
    output["alerts"] = sum(map(len,run["actual"].values()))
    for key,expr in {
        "storagePeakBpPct": 'max(fs_flink_task_backpressured_ms_per_second{job_name="fleetsentinel_storage"}) / 10',
        "alertPeakBpPct": 'max(fs_flink_task_backpressured_ms_per_second{job_name="fleetsentinel_alerts"}) / 10',
        "storagePeakLag": 'sum(fs_flink_source_pending_records{job_name="fleetsentinel_storage"} >= 0)',
        "peakMeanInsertMs": '1000*sum(rate(fs_flink_clickhouse_seconds_total[20s]))/sum(rate(fs_flink_clickhouse_calls_total[20s]))',
    }.items():
        values = samples(expr,run["started"],run["finished"])
        output[key] = round(max(values),2) if values else None
        output[key+"Samples"] = len(values)
    return output

if __name__ == "__main__":
    for file in sys.argv[1:]:
        print(json.dumps(measure(Path(file))),flush=True)
