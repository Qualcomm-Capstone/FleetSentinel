"""Build a promtool suite from exactly the PrometheusRule installed in Kubernetes."""

import json
import sys
from pathlib import Path

base = Path(__file__).parent
out = Path(sys.argv[1])
(out / "rules.json").write_text(json.dumps(json.loads((base / "rules.yaml").read_text())["spec"]))
task = "flink_taskmanager_job_task_"
op = task + "operator_"
job = "fleetsentinel_alerts"
source = "Source:_kafka_alert_input"
series = []


def add(name, labels, values):
    label_text = ",".join(k + '="' + v + '"' for k, v in labels.items())
    series.append({"series": f"{name}{{{label_text}}}", "values": values})


for sub in ("0", "1"):
    common = dict(job_name=job, subtask_index=sub)
    add(
        op + "numRecordsOut",
        {**common, "operator_name": source},
        "0+10x12" if sub == "0" else "0 10 20 30 0 10 20 30 40 50 60 70 80",
    )
    add(op + "numRecordsOut", {**common, "operator_name": "dedup"}, "0+99x12")
    add(
        op + "pendingRecords",
        {**common, "operator_name": source},
        "7+0x12" if sub == "0" else "-1+0x12",
    )
    add(
        task + "busyTimeMsPerSecond",
        {**common, "task_name": "dedup"},
        "800+0x12" if sub == "0" else "200+0x12",
    )
add(op + "insert_reason_rows", dict(reason="batch", job_name="fleetsentinel_storage"), "0+100x12")
add(op + "insert_reason_calls", dict(reason="batch", job_name="fleetsentinel_storage"), "0+2x12")
add(op + "insert_reason_calls", dict(reason="close", job_name="fleetsentinel_storage"), "0+0x12")
add(op + "decode_reason_dlq", dict(reason="bad", job_name="fleetsentinel_storage"), "0+1x12")
add(op + "decode_reason_dlq", dict(reason="bad", job_name=job), "0+1x12")


def query(expr, value):
    samples = [] if value is None else [{"labels": "{}", "value": value}]
    return {"expr": expr, "eval_time": "60s", "exp_samples": samples}


checks = [
    query("sum(rate(fs_flink_source_records_total[20s]))", 4),
    query("sum(fs_flink_source_pending_records >= 0)", 7),
    query("max(fs_flink_task_busy_ms_per_second)/10", 80),
    query(
        "sum(rate(fs_flink_clickhouse_rows_total[20s])) / (sum(rate(fs_flink_clickhouse_calls_total[20s])) > 0)",
        50,
    ),
    query('sum(rate(fs_flink_clickhouse_calls_total{reason="close"}[20s])) > 0', None),
    query("sum(rate(fs_flink_dlq_total[20s]))", 0.2),
    query('sum(fs_flink_source_records_total{job_name="missing"})', None),
]
reset = query("sum(rate(fs_flink_source_records_total[20s]))", 10 / 3)
reset["eval_time"] = "25s"
checks.append(reset)
suite = {
    "fuzzy_compare": True,
    "rule_files": ["rules.json"],
    "evaluation_interval": "5s",
    "tests": [{"interval": "5s", "input_series": series, "promql_expr_test": checks}],
}
(out / "suite.json").write_text(json.dumps(suite))
