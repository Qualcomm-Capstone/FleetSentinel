"""Panel query definitions. The signal label is the interface to metrics.js."""
import json
import re

DS = {"type": "prometheus", "uid": "prometheus"}


def rate(name, period="1m"):
    return f"sum(rate({name}[{period}]))"


def query(signals):
    # The signal label distinguishes metrics while keeping per-instance identity.
    return " or\n".join(f'label_replace(({expr}), "signal", "{key}", "", ".*")'
                        for key, expr in signals.items())


def targets_for(topics):
    # Alloy also labels the exporter Pod and its node. Only exported_* identifies
    # the workload. Reject stale collector samples and join Pod status by UID.
    fresh = 'topk(1, timestamp(up{job="kube-state-metrics"} == 1) > time()-30)'

    def ksm(expr):
        return f"({expr}) and on(instance) {fresh}"

    pods = {
        "podInfo": ksm("timestamp(kube_pod_info) > time()-30"),
        "phase": ksm("kube_pod_status_phase == 1"),
        "ready": ksm('kube_pod_status_ready{condition="true"}'),
        "restarts": "sum by(uid)(" + ksm("kube_pod_container_status_restarts_total") + ")",
        "waiting": ksm("kube_pod_container_status_waiting_reason == 1"),
        "terminating": ksm("kube_pod_deletion_timestamp > 0"),
        "start": ksm("kube_pod_start_time"),
    }
    for resource in ("cpu", "memory"):
        expr = 'kube_pod_container_resource_requests{resource="' + resource + '"}'
        pods[resource + "Request"] = "sum by(uid)(" + ksm(expr) + ")"
    nodes = {
        "nodeInfo": ksm("timestamp(kube_node_info) > time()-30"),
        "nodeReady": ksm('kube_node_status_condition{condition="Ready",status="true"}'),
        "cpuUsed": '100 * (1 - avg by(node)(rate(node_cpu_seconds_total{mode="idle"}[1m])))',
        "memUsed": '100 * (1 - max by(node)(node_memory_MemAvailable_bytes) / max by(node)(node_memory_MemTotal_bytes))',
        "jobBp": 'max by(pod,job_name)(fs_flink_task_backpressured_ms_per_second) / 10',
        "jobBusy": 'max by(pod,job_name)(fs_flink_task_busy_ms_per_second) / 10',
        "jobLag": 'sum by(pod,job_name)(fs_flink_source_pending_records >= 0)',
    }
    records, alerts = (json.dumps(topics[key]) for key in ("KAFKA_TOPIC_RECORDS", "KAFKA_TOPIC_ALERTS"))
    names = "|".join(re.escape(topics["KAFKA_TOPIC_" + key]) for key in ("RECORDS", "ALERTS", "DLQ"))
    isr = 'fleet_kafka_isr{topic=~' + json.dumps(names) + '}'
    flow = {
        "input": rate('fleet_kafka_messages_total{topic=' + records + '}'),
        "rows": rate("fs_flink_clickhouse_rows_total"),
        "bp": 'max(fs_flink_task_backpressured_ms_per_second{job_name="fleetsentinel_storage"}) / 10',
        "lag": 'sum(fs_flink_source_pending_records{job_name="fleetsentinel_storage"} >= 0)',
        "connected": "max(fleet_bridge_connected)",
        "bridgeRate": rate("fleet_bridge_delivery_seconds_count"),
        "bridgeErrors": "sum(increase(fleet_bridge_errors_total[5m]))",
        "isr": "min(max by(topic,partition)(" + isr + "))",
        "under": "sum(fleet_kafka_under_replicated)",
        "merges": "sum(ClickHouseMetrics_Merge)",
        "alertsOut": rate('fleet_kafka_messages_total{topic=' + alerts + '}'),
        "jobs": "max(flink_jobmanager_numRunningJobs)",
        "insertMs": rate("fs_flink_clickhouse_seconds_total") + " * 1000 / " + rate("fs_flink_clickhouse_calls_total"),
        "insertErrors": "sum(increase(fs_flink_clickhouse_errors_total[5m]))",
        "samples": rate("cortex_distributor_received_samples_total"),
        "logs": rate("loki_distributor_lines_received_total"),
        "spans": "sum(tempo_distributor_spans_received_total)",
        "latest": "max(" + fresh + ")",
    }
    tcp = {
        "observer": "fleet_tcp_observer_timestamp_seconds",
        "tcpIn": "fleet_tcp_in_bytes_per_second",
        "tcpOut": "fleet_tcp_out_bytes_per_second",
        "tcpFirst": "fleet_tcp_first_activity_seconds",
        "tcpSeen": "fleet_tcp_last_activity_seconds",
        "tcpSamples": "fleet_tcp_rtt_samples",
        "tcpRtt": "1000 * fleet_tcp_srtt_seconds",
        "insertCalls": "sum by(pod)(rate(fs_flink_clickhouse_calls_total[1m]))",
        "insertTime": "1000 * sum by(pod)(rate(fs_flink_clickhouse_seconds_total[1m]))",
    }
    return [
        dict(refId=ref, expr=query(group), legendFormat="{{signal}} {{exported_pod}} {{exported_node}} {{uid}}",
             instant=True, range=False, editorMode="code", format="time_series", datasource=DS)
        for ref, group in [("A", flow), ("B", nodes), ("C", pods), ("D", tcp)]]
