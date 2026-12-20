"""Opt-in actual nuScenes -> MQTT/Kafka/Flink/ClickHouse + HTTPS/MinIO audit."""
from collections import Counter
from contextlib import contextmanager, ExitStack
from datetime import datetime, timezone
from http.client import HTTPException
import hashlib
import json
import os
from pathlib import Path
import queue
import socket
import threading
import time
import uuid

from confluent_kafka.admin import AdminClient, NewTopic
import pytest
from nuscenes.nuscenes import NuScenes
from nuscenes.can_bus.can_bus_api import NuScenesCanBus
from mcap.reader import make_reader

from fleetsentinel_ingest.telemetry_codec import decode_protobuf, encode_signal, protobuf_bytes, protobuf_row
from fleetsentinel_ingest.incident_signals import SAMPLE_INTERVAL_US, SIGNAL_TOPIC, selected_signal
from fleetsentinel_ingest.collection_policy import Collector, Policy
from tests.reference_bridge import KafkaWriter
from fleetsentinel_ingest.mqtt_runtime import EdgeRuntime
from tests.reference_bridge import Bridge
from fleetsentinel_ingest.mqtt_contract import Batch, canonical
from fleetsentinel_ingest.nuscenes_player import iter_scene_events, scene_calibration
from fleetsentinel_ingest.nuscenes_runtime import SceneReplay
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.raw_store import RawStore
from fleetsentinel_ingest.raw_recorder import RawRecorder
from fleetsentinel_ingest.transmission import RawTransmissionScheduler
from fleetsentinel_ingest.clip_upload import ClipUploader
from tests.test_mqtt_integration import ROOT, run, connect, broker
from tests.test_webots_pipeline_live import (eventually, flink, ch_rows, topic_snapshot,
                                           cleanup_container, assert_float64_values)
from tests.webots_raw_pipeline_support import clip_services, validate_references
from tests.nuscenes_latency_support import TimedClipTransport, CatalogProbe, latency_summary

pytestmark = pytest.mark.skipif(os.environ.get("RUN_NUSCENES_PIPELINE") != "1",
                                reason="explicit real nuScenes container pipeline gate")


@contextmanager
def storage_pipeline(tmp_path, evidence_dir, run_id, report):
    jar = ROOT / "flink-pipeline/build/libs/flink-pipeline-0.1.0.jar"
    assert flink("overview")["slots-available"] >= 1
    report["existing_jobs_before"] = flink("jobs/overview")["jobs"]
    def free_port():
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]
    kafka_port, ch_port = free_port(), free_port()
    kafka_container, ch_container = "fleet-nusc-kafka-" + run_id, "fleet-nusc-ch-" + run_id
    bootstrap = f"127.0.0.1:{kafka_port}"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    topics = {kind: f"nusc-{run_id}.{kind}" for kind in ("records", "dlq")}
    kafka_started = ch_started = False
    uploaded = job = None
    report["cleanup_errors"] = []
    try:
        kafka_started = True  # docker run may create the container and then time out.
        run("docker", "run", "-d", "--name", kafka_container, "--network", "fleet",
            "--memory", "640m", "--memory-swap", "640m", "-p", f"127.0.0.1:{kafka_port}:9094",
            "-e", "KAFKA_HEAP_OPTS=-Xms128m -Xmx256m", "-e", "KAFKA_NODE_ID=1",
            "-e", "KAFKA_LOG_CLEANER_DEDUPE_BUFFER_SIZE=16777216",
            "-e", "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=3",
            "-e", "KAFKA_PROCESS_ROLES=broker,controller",
            "-e", "KAFKA_LISTENERS=INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:9094",
            "-e", f"KAFKA_ADVERTISED_LISTENERS=INTERNAL://{kafka_container}:9092,EXTERNAL://127.0.0.1:{kafka_port}",
            "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT",
            "-e", "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL", "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
            "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1", "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
            "apache/kafka:4.0.0")
        def kafka_ready():
            try:
                return bool(admin.list_topics(timeout=1).brokers)
            except Exception:
                status = run("docker", "inspect", kafka_container, "--format", "{{.State.Status}}")
                assert status == "running", "test Kafka exited; inspect saved kafka_log_tail"
                return False
        eventually(kafka_ready, 90, "isolated Kafka")
        # The production image defaults to hundreds of background threads and
        # trace/system logs. Bound only this disposable, tiny validation server.
        ch_config = tmp_path / "clickhouse-validation.xml"
        ch_config.write_text("""<clickhouse>
          <logger><level>warning</level></logger>
          <max_server_memory_usage>536870912</max_server_memory_usage>
          <background_schedule_pool_size>8</background_schedule_pool_size>
          <background_buffer_flush_schedule_pool_size>2</background_buffer_flush_schedule_pool_size>
          <background_message_broker_schedule_pool_size>2</background_message_broker_schedule_pool_size>
          <background_distributed_schedule_pool_size>2</background_distributed_schedule_pool_size>
          <background_pool_size>4</background_pool_size>
          <background_merges_mutations_concurrency_ratio>8</background_merges_mutations_concurrency_ratio>
          <text_log remove="1"/><trace_log remove="1"/><metric_log remove="1"/>
          <asynchronous_metric_log remove="1"/><part_log remove="1"/>
          <processors_profile_log remove="1"/><background_schedule_pool_log remove="1"/>
        </clickhouse>""")
        ch_started = True
        run("docker", "run", "-d", "--name", ch_container, "--network", "fleet",
            "--memory", "768m", "--memory-swap", "768m", "-p", f"127.0.0.1:{ch_port}:8123",
            "-e", "CLICKHOUSE_DB=fleet", "-e", "CLICKHOUSE_USER=fleet", "-e", "CLICKHOUSE_PASSWORD=fleet",
            "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", "--ulimit", "nofile=262144:262144",
            "-v", f"{ch_config}:/etc/clickhouse-server/config.d/validation.xml:ro",
            "-v", f"{ROOT / 'infra/clickhouse/001-schema.sql'}:/docker-entrypoint-initdb.d/001-schema.sql:ro",
            "clickhouse:26.3")
        def ch_ready():
            try:
                return bool(ch_rows("SELECT count() FROM fleet.signals", ch_port))
            except (OSError, HTTPException):
                assert run("docker", "inspect", ch_container, "--format", "{{.State.Status}}") == "running"
                return False
        eventually(ch_ready, 90, "isolated ClickHouse schema")
        report["clickhouse_schema"] = ch_rows("SHOW CREATE TABLE fleet.signals_raw", ch_port)
        report["infrastructure"] = "isolated MQTT/Kafka/ClickHouse; shared Flink free slots; RF=1, not HA"
        for kind, name in topics.items():
            future = admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1,
                config={"min.insync.replicas": "1", "retention.ms": "3600000"})])[name]
            future.result(30)
        boundary = "fleet" + run_id
        jar_bytes = jar.read_bytes()
        report["jar_sha256"] = hashlib.sha256(jar_bytes).hexdigest()
        payload = (f'--{boundary}\r\nContent-Disposition: form-data; name="jarfile"; filename="nuscenes-{run_id}.jar"\r\n'
                   'Content-Type: application/java-archive\r\n\r\n').encode() + jar_bytes + f'\r\n--{boundary}--\r\n'.encode()
        uploaded = flink("jars/upload", body=payload, headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})["filename"].rsplit("/", 1)[-1]
        args = ["--bootstrap", kafka_container + ":9092", "--topic", topics["records"],
                "--group", "nusc-" + run_id, "--checkpoint-ms", "2000", "--dlq-topic", topics["dlq"],
                "--clickhouse", f"jdbc:ch://{ch_container}:8123/fleet", "--clickhouse-user", "fleet",
                "--clickhouse-password", "fleet", "--batch-size", "1000"]
        job = flink(f"jars/{uploaded}/run", body=json.dumps(dict(
            entryClass="io.fleetsentinel.pipeline.StoragePipeline", programArgsList=args,
            parallelism=1)).encode(), headers={"Content-Type": "application/json"})["jobid"]
        report.update(job=job, topics=topics)
        def ready():
            state = flink(f"jobs/{job}")
            assert state["state"] not in ("FAILED", "CANCELED"), state
            return (state["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in state["vertices"])
                    and flink(f"jobs/{job}/checkpoints")["counts"]["completed"] > 0)
        eventually(ready, 120, "Flink storage job checkpoint")
        yield bootstrap, topics, ch_port
    finally:
        if job:
            try:
                flink(f"jobs/{job}?mode=cancel", method="PATCH")
                eventually(lambda: flink(f"jobs/{job}")["state"] in ("CANCELED", "FAILED", "FINISHED"),
                           60, "owned Flink job cancellation")
            except Exception as exc:
                report['cleanup_errors'].append(f'Flink job {job}: {exc}')
        if uploaded:
            try:
                flink(f"jars/{uploaded}", method="DELETE")
            except Exception as exc:
                report['cleanup_errors'].append(f'Flink jar {uploaded}: {exc}')
        if ch_started:
            cleanup_container(ch_container, "clickhouse", report)
        if kafka_started:
            cleanup_container(kafka_container, "kafka", report)
        (evidence_dir / "result.json").write_text(json.dumps(report, indent=2))


def micros(value):
    if isinstance(value, datetime):
        delta = value - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
    return value


def percentile(values, p):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * p))] if ordered else None


def test_actual_nuscenes_batch_operator_live_and_complete_storage(broker, tmp_path):
    run_id = uuid.uuid4().hex[:12]
    evidence = ROOT / 'data/nuscenes-pipeline-validation' / run_id
    evidence.mkdir(parents=True)
    report = dict(run_id=run_id, passed=False, scene=os.environ.get('NUSCENES_TEST_SCENE', 'scene-0535'),
                  infrastructure='local Docker; RF=1; not cloud latency/HA')
    print('NUSCENES_EVIDENCE=' + str(evidence), flush=True)
    def save():
        (evidence / 'result.json').write_text(json.dumps(report, indent=2, allow_nan=False))
    save()
    root = ROOT / 'data/nuscenes'
    nusc = NuScenes(version='v1.0-trainval', dataroot=str(root), verbose=False)
    scene = next((s for s in nusc.scene if s['name'] == report['scene']), None)
    assert scene is not None, f"{report['scene']} not installed; set NUSCENES_TEST_SCENE to an available scene"
    can = NuScenesCanBus(str(root))
    vehicle = 'vehicle-1'
    source_counts = Counter()
    source_raw = Counter()
    source_rows = {'signal': [], 'perception': []}
    for event in iter_scene_events(nusc, scene, vehicle, can):
        source_counts[event.kind] += 1
        if event.kind == 'raw':
            source_raw[event.channel, event.sensor_time, hashlib.sha256(event.raw_bytes(root)).hexdigest()] += 1
        else:
            source_rows[event.kind].append(event.row)
    report['source_counts'] = dict(source_counts)
    raw_report = report['raw_upload'] = dict(passed=False, files=[], cleanup_errors=[])
    try:
        with storage_pipeline(tmp_path, evidence, run_id, report) as (bootstrap, topics, ch_port):
            with clip_services(broker=broker, bootstrap=bootstrap, topic=topics['records'], vehicle=vehicle,
                               tmp_path=tmp_path, evidence_dir=evidence, run_id=run_id, raw_report=raw_report) as services:
                with ExitStack() as resources:
                    store = resources.enter_context(TelemetryStore(evidence / 'edge.sqlite', vehicle))
                    raw = RawStore(store, evidence / 'raw', max_bytes=2 * 1024 ** 3)
                    edge = connect(broker, vehicle, [f'fleet/v1/{vehicle}/ack/+', f'fleet/v1/{vehicle}/command', f'fleet/v1/{vehicle}/clip/response'])
                    resources.callback(edge.close)
                    operator = connect(broker, 'command-service', ['fleet/v1/+/reported'])
                    resources.callback(operator.close)
                    bridge_conn = connect(broker, 'bridge', ['$share/ingestion/fleet/v1/+/up/+'])
                    resources.callback(bridge_conn.close)
                    writer = KafkaWriter(bootstrap)
                    resources.callback(writer.close)
                    bridge = Bridge(writer, bridge_conn.publish, topic=topics['records'])
                    wires, errors, receipts = [], [], []
                    stop = threading.Event()
                    def receive(topic, wire):
                        batch = Batch.parse(wire, topic)
                        wires.append((time.time_ns() // 1000, batch))
                        bridge.receive(topic, wire)
                    def bridge_worker():
                        try:
                            while not stop.wait(.002):
                                bridge_conn.drain(receive)
                                writer.poll()
                        except BaseException as exc:
                            errors.append(repr(exc))
                    worker = threading.Thread(target=bridge_worker)
                    worker.start()
                    def stop_worker():
                        stop.set(); worker.join(5)
                    resources.callback(stop_worker)
                    raw_rate_mib = int(os.environ.get('NUSCENES_RAW_RATE_MIB', '4'))
                    assert raw_rate_mib > 0
                    transport = TimedClipTransport(edge, vehicle, object_ca=services.pki / 'ca/ca.crt',
                                                   rate_bytes=raw_rate_mib * 1024 ** 2)
                    uploader = ClipUploader(store, raw, transport)
                    resources.callback(uploader.close)
                    collector = Collector(store, Policy(channels=('*',), normal_ms=10000, focus_ms=0),
                                          raw_store=raw, clip_uploader=uploader)
                    runtime = EdgeRuntime(collector, edge, queue.Queue())
                    recorder = RawRecorder(raw, scene_id=scene['token'], calibration=scene_calibration(nusc, scene))
                    resources.callback(recorder.close)
                    raw_sender = RawTransmissionScheduler(collector, recorder)
                    epoch, mono = time.time_ns() // 1000, time.monotonic_ns() // 1000
                    player = SceneReplay(iter_scene_events(nusc, scene, vehicle, can), collector, recorder,
                                         source_id='v1.0-trainval:' + scene['token'], dataroot=root,
                                         epoch_us=epoch, monotonic_us=mono)
                    report['epoch_us'] = epoch
                    report['raw_min_segment_ms'] = raw_sender.min_segment_ms
                    report['raw_rate_mib'] = raw_rate_mib
                    catalog_probe = CatalogProbe(ch_port, vehicle, services.s3)
                    resources.callback(catalog_probe.close)
                    receipt_times = {}
                    def receive_report(topic, body):
                        value = json.loads(body)
                        receipt_times.setdefault(value['command_id'], time.time_ns() // 1000)
                        receipts.append(value)
                    uploader.start()
                    command_sent = False
                    clip_sent = False
                    clip_start, clip_end = epoch + 13_000_000, epoch + 16_000_000
                    report['raw_policy'] = 'anomaly_or_clip_request'
                    next_print = 0
                    server_samples = report['server_visibility'] = []
                    next_server_sample = 0
                    closed_at = {}
                    completed_at = {}
                    start = time.monotonic()
                    while time.monotonic() - start < 600:
                        now, elapsed = time.time_ns() // 1000, time.monotonic() - start
                        if elapsed >= 12 and not command_sent:
                            assert wires, 'normal 10s window did not transmit before the operator request'
                            report['command_sent_s'] = (now - epoch) / 1e6
                            operator.publish(f'fleet/v1/{vehicle}/command', canonical(dict(
                                command_id='live-' + run_id, vehicle_id=vehicle, type='collection_policy', version=1,
                                expires_at_ms=now // 1000 + 60000,
                                policy={'channels': ['*'], 'normal_ms': 10000, 'focus_ms': 0, 'focus_until_ms': now // 1000 + 60000})))
                            command_sent = True
                        if (elapsed >= 18 and not clip_sent and recorder._last is not None
                                and recorder._last >= clip_end and not store.db.execute(
                                    "SELECT 1 FROM raw_files WHERE state='OPEN' AND t_start_us<? AND t_end_us>?",
                                    (clip_end, clip_start)).fetchone()):
                            # Signal focus was applied, but does not authorize raw uploads.
                            assert collector.policy.version == 1
                            assert not raw.pending_files() and not uploader.diagnostics()
                            assert store.db.execute('SELECT count(*) FROM raw_selections').fetchone()[0] == 0
                            assert not services.s3.list_objects_v2(Bucket='fleet-raw').get('Contents')
                            assert not services.s3.list_multipart_uploads(Bucket='fleet-raw').get('Uploads')
                            assert int(ch_rows(f"SELECT count() AS n FROM fleet.segments WHERE vehicle_id='{vehicle}'", ch_port)[0]['n']) == 0
                            report['no_raw_upload_before_request'] = True
                            request_us = time.time_ns() // 1000
                            report['clip_request_s'] = (request_us - epoch) / 1e6
                            report['clip_window_s'] = [13, 16]
                            report['requested_frames_already_captured'] = True
                            operator.publish(f'fleet/v1/{vehicle}/command', canonical(dict(
                                command_id='clip-' + run_id, vehicle_id=vehicle, type='clip_request',
                                expires_at_ms=now // 1000 + 60000, start_us=clip_start, end_us=clip_end)))
                            clip_sent = True
                            catalog_probe.active.set()
                        runtime.tick(now // 1000, time.monotonic_ns() // 1000000)
                        if collector.policy.version == 1 and 'command_applied_s' not in report:
                            report['command_applied_s'] = (time.time_ns() // 1000 - epoch) / 1e6
                        player.tick(now // 1000, time.monotonic_ns() // 1000)
                        raw_sender.tick(now // 1000)
                        operator.drain(receive_report)
                        with store.lock:
                            files = store.db.execute('SELECT id,state,receipt,t_start_us,t_end_us FROM raw_files').fetchall()
                            selected_ids = {row[0] for row in store.db.execute('SELECT DISTINCT file_id FROM raw_selections')}
                        for fid, state, receipt, lo, hi in files:
                            if state == 'CLOSED': closed_at.setdefault(fid, time.time_ns() // 1000)
                            if receipt: completed_at.setdefault(fid, time.time_ns() // 1000)
                        assert not errors, errors
                        assert not catalog_probe.errors, catalog_probe.errors
                        assert not any(k in uploader.diagnostics() for k in ('FAILED', 'ABORTED')), uploader.diagnostics()
                        if player.done and 'capture_elapsed_s' not in report:
                            report['capture_elapsed_s'] = elapsed
                            report['max_capture_lag_ms'] = player.max_lag_us / 1000
                        if elapsed >= next_server_sample and elapsed <= 35:
                            visibility = ch_rows(f"SELECT count() AS n,max(toUnixTimestamp64Micro(sensor_time)) AS latest FROM fleet.signals WHERE vehicle_id='{vehicle}'", ch_port)[0]
                            sampled = time.time_ns() // 1000
                            server_samples.append(dict(elapsed_s=(sampled - epoch) / 1e6,
                                signal_rows=int(visibility['n']), latest_sensor_s=(int(visibility['latest']) - epoch) / 1e6 if int(visibility['n']) else None))
                            next_server_sample = elapsed + 1
                        if elapsed >= next_print:
                            print('NUSCENES_PROGRESS=' + json.dumps(dict(elapsed_s=round(elapsed, 2), admitted=player.counts,
                                scheduled=store.scheduled(), pending_ack=store.pending(), uploads=uploader.diagnostics())), flush=True)
                            next_print = elapsed + 10
                        if (player.done and store.scheduled() == store.pending() == store.deferred_history() == 0
                                and clip_sent and selected_ids and not raw.pending_files()
                                and selected_ids <= completed_at.keys()
                                and len(catalog_probe.snapshot()) == len(selected_ids)):
                            break
                        time.sleep(.005)
                    assert player.done and store.scheduled() == store.pending() == store.deferred_history() == 0
                    assert not raw.pending_files(), uploader.diagnostics()
                    assert command_sent and receipts and receipts[0]['status'] == 'applied'
                    assert any(r['command_id'] == 'clip-' + run_id and r['status'] == 'applied' for r in receipts)
                    report['all_receipts_elapsed_s'] = time.monotonic() - start
                    report['command_receipts'] = receipts
                    report['command_apply_latency_ms'] = (report['command_applied_s'] - report['command_sent_s']) * 1000
                    assert player.counts == source_counts
                    report['admitted_counts'] = player.counts
                    first = min(t for t, _ in wires)
                    report['first_telemetry_arrival_s'] = (first - epoch) / 1e6
                    assert 9.9 <= report['first_telemetry_arrival_s'] < report['command_sent_s']
                    live_delays, admission_delays = [], []
                    wire_log = []
                    for arrived, batch in wires:
                        wire_log.append(dict(arrival_s=(arrived - epoch) / 1e6, stream=batch.stream, records=len(batch.records), batch_id=batch.batch_id))
                        for record in batch.records:
                            row = protobuf_row(record.kind, record.payload)
                            source_s = (micros(row['sensor_time']) - epoch) / 1e6
                            if source_s >= report['command_applied_s'] + .5:
                                live_delays.append((arrived - micros(row['sensor_time'])) / 1000)
                                if record.kind == 'signal':
                                    admission_delays.append((arrived - micros(row['log_time'])) / 1000)
                    report['live_sensor_to_mqtt_ms'] = {k: percentile(live_delays, p) for k, p in [('p50', .5), ('p95', .95), ('max', 1)]}
                    report['live_admission_to_mqtt_ms'] = {k: percentile(admission_delays, p) for k, p in [('p50', .5), ('p95', .95), ('max', 1)]}
                    assert live_delays and admission_delays
                    (evidence / 'mqtt-arrivals.json').write_text(json.dumps(wire_log, indent=2))
                    # Independently compare source rows with the admitted records, undoing only clock rebasing.
                    def original_row(kind, row):
                        row = dict(row)
                        row['sensor_time'] = micros(row['sensor_time'])
                        if kind == 'signal':
                            row.pop('log_time')  # Replay admission time, not a source field.
                        return canonical(row)
                    source_values = Counter((kind, original_row(kind, row))
                                            for kind, rows in source_rows.items() for row in rows)
                    stored_values = Counter()
                    expected_context = Counter()
                    last_context = {}
                    for kind, payload in store.db.execute('SELECT kind,payload FROM ring ORDER BY id'):
                        row = protobuf_row(kind, payload)
                        # Incident MCAPs include a sampled signal track alongside the sensor frames.
                        if kind == 'signal' and (context := selected_signal(row)) is not None:
                            stamp, channel = row['sensor_time'], row['channel']
                            if stamp - last_context.get(channel, -SAMPLE_INTERVAL_US) >= SAMPLE_INTERVAL_US:
                                last_context[channel] = stamp
                                digest = hashlib.sha256(protobuf_bytes(encode_signal(context))).hexdigest()
                                expected_context[SIGNAL_TOPIC, stamp - epoch + player.source_start, digest] += 1
                        row['sensor_time'] = micros(row['sensor_time']) - epoch + player.source_start
                        stored_values[kind, original_row(kind, row)] += 1
                    assert stored_values == source_values
                    report['exact_source_record_match'] = True
                    # Kafka audit: every unique payload must equal the durable local record multiset.
                    messages, high = topic_snapshot(bootstrap, topics['records'])
                    unique = {}
                    for message in messages:
                        headers = {k: v.decode() for k, v in message.headers()}
                        if headers['kind'] == 'RECORD_KIND_SEGMENT_REF': continue
                        key = (headers['vehicle_id'], headers['boot_id'], int(headers['seq']))
                        assert key not in unique or unique[key][1] == message.value()
                        kind = headers['kind'].removeprefix('RECORD_KIND_').lower()
                        unique[key] = (kind, message.value())
                    actual = Counter((kind, hashlib.sha256(payload).hexdigest()) for kind, payload in unique.values())
                    local = Counter((kind, hashlib.sha256(protobuf_bytes(payload)).hexdigest())
                                    for kind, payload in store.db.execute('SELECT kind,payload FROM ring'))
                    assert actual == local and len(unique) == source_counts['signal'] + source_counts['perception']
                    report['kafka'] = dict(unique_records=len(unique), exact_local_payload_match=True, end_offset=high)
                    # ClickHouse audit compares every value, timestamp, kind and identity.
                    for kind, table in [('signal', 'signals'), ('perception', 'perception')]:
                        wanted = {key: decode_protobuf(kind, payload)
                                  for key, (k, payload) in unique.items() if k == kind}
                        rows = []
                        def stored():
                            nonlocal rows
                            rows = ch_rows(f"SELECT *,toUnixTimestamp64Micro(sensor_time) AS sensor_us FROM fleet.{table} WHERE vehicle_id='{vehicle}'", ch_port)
                            return len(rows) == len(wanted)
                        eventually(stored, 120, 'complete ClickHouse ' + kind)
                        for row in rows:
                            expected = wanted[row['vehicle_id'], row['boot_id'], int(row['seq'])]
                            for field, value in expected.items():
                                if field == 'sensor_time': assert int(row['sensor_us']) == micros(value)
                                elif field == 'log_time':
                                    parsed = datetime.fromisoformat(row[field]).replace(tzinfo=timezone.utc)
                                    assert micros(parsed) == micros(value)
                                elif isinstance(value, float) or field in ('values_num', 'values_vec'):
                                    assert_float64_values(row[field], value)
                                else: assert row[field] == value, (kind, field, row[field], value)
                        report['clickhouse_' + kind] = dict(rows=len(rows), all_fields_match=True)
                    # All raw frames remain local. Only files intersecting the request reach S3.
                    object_raw, local_raw, selected_raw = Counter(), Counter(), Counter()
                    records = store.db.execute('SELECT id,t_start_us,t_end_us,metadata,receipt,sha256,size_bytes FROM raw_files ORDER BY t_start_us').fetchall()
                    for fid, lo, hi, meta, receipt, sha, size in records:
                        selected = lo < clip_end and hi > clip_start
                        assert (fid in selected_ids) == selected
                        with raw._path(fid).open('rb') as stream:
                            for _, channel, msg in make_reader(stream).iter_messages():
                                key = (channel.topic, msg.log_time // 1000 - epoch + player.source_start,
                                       hashlib.sha256(msg.data).hexdigest())
                                local_raw[key] += 1
                                if selected:
                                    selected_raw[key] += 1
                        if not selected:
                            assert receipt is None
                            continue
                        receipt = json.loads(receipt)
                        uri = receipt['blob_uri'].removeprefix('s3://'); bucket, key = uri.split('/', 1)
                        target = evidence / 'download.mcap'
                        services.s3.download_file(bucket, key, str(target))
                        with target.open('rb') as stream:
                            assert hashlib.file_digest(stream, 'sha256').hexdigest() == sha
                            stream.seek(0)
                            for _, channel, msg in make_reader(stream).iter_messages():
                                object_raw[channel.topic, msg.log_time // 1000 - epoch + player.source_start, hashlib.sha256(msg.data).hexdigest()] += 1
                        target.unlink()
                        raw_report['files'].append(dict(file_id=fid, start_us=lo, end_us=hi, metadata=json.loads(meta),
                            receipt=receipt, sha256=sha, size_bytes=size,
                            sealed_s=(closed_at[fid] - epoch) / 1e6, completed_s=(completed_at[fid] - epoch) / 1e6))
                    assert local_raw == source_raw + expected_context
                    assert object_raw == selected_raw
                    raw_report['local_context_messages'] = sum(expected_context.values())
                    raw_report['uploaded_context_messages'] = sum(n for (topic, _, _), n in object_raw.items()
                                                                  if topic == SIGNAL_TOPIC)
                    object_raw = Counter({k: n for k, n in object_raw.items() if k[0] != SIGNAL_TOPIC})
                    requested_source = Counter({key: count for key, count in source_raw.items()
                                                if clip_start <= key[1] - player.source_start + epoch < clip_end})
                    assert not requested_source - object_raw
                    assert 0 < sum(object_raw.values()) < sum(source_raw.values())
                    raw_report.update(local_frames=sum(source_raw.values()), local_source_match=True,
                                      local_only_files=len(records) - len(selected_ids),
                                      uploaded_only_requested_segments=True,
                                      requested_source_frames=sum(requested_source.values()))
                    sql = "SELECT json_agg(row_to_json(v)) FROM (SELECT j.id,j.state,j.actual_sha256,j.actual_size_bytes,o.published_at IS NOT NULL AS kafka_acked,(extract(epoch from j.created_at)*1000000)::bigint AS created_us,(extract(epoch from o.created_at)*1000000)::bigint AS verified_us,(extract(epoch from o.published_at)*1000000)::bigint AS published_us FROM clip_upload_jobs j JOIN clip_upload_outbox o ON o.job_id=j.id ORDER BY j.id) v"
                    server_jobs = json.loads(run('docker', 'exec', services.pg_name, 'psql', '-U', 'fleet', '-d', 'fleetsentinel', '-Atc', sql))
                    by_id = {f['receipt']['id']: f for f in raw_report['files']}
                    assert len(server_jobs) == len(by_id)
                    for row in server_jobs:
                        assert row['state'] == 'COMPLETED' and row['kafka_acked']
                        assert row['actual_sha256'] == by_id[row['id']]['sha256']
                        assert row['actual_size_bytes'] == by_id[row['id']]['size_bytes']
                    report['request_latency'] = latency_summary(request_us, receipt_times['clip-' + run_id],
                        server_jobs, transport.operations, catalog_probe.snapshot())
                    report['request_latency']['catalog_poll_interval_ms'] = catalog_probe.poll_seconds * 1000
                    (evidence / 'clip-transport-timing.json').write_text(json.dumps(transport.operations, indent=2))
                    (evidence / 'request-latency.json').write_text(json.dumps(report['request_latency'], indent=2))
                    assert not services.s3.list_multipart_uploads(Bucket='fleet-raw').get('Uploads')
                    assert len(services.s3.list_objects_v2(Bucket='fleet-raw').get('Contents', [])) == len(selected_ids)
                    raw_report.update(storage_verified=True, individual_frames=sum(object_raw.values()),
                                      exact_source_payload_match=True, server_receipts=server_jobs,
                                      frames_by_channel=dict(Counter({channel: sum(n for (c, ts, h), n in object_raw.items() if c == channel) for channel in {key[0] for key in object_raw}})),
                                      bytes=sum(f['size_bytes'] for f in raw_report['files']))
                    validate_references(raw_report, messages, ch_port, vehicle, evidence)
                    assert not topic_snapshot(bootstrap, topics['dlq'])[0]
                    delays = [(completed_at[f['file_id']] - f['end_us']) / 1000 for f in raw_report['files']]
                    raw_report['last_frame_to_receipt_ms'] = {k: percentile(delays, p) for k, p in [('p50', .5), ('p95', .95), ('max', 1)]}
                    report['passed'] = True
                    save()
    finally:
        save()
    assert not report['cleanup_errors']
    assert not raw_report['cleanup_errors']
    print('NUSCENES_RESULT=' + json.dumps({k: v for k, v in report.items() if k not in ('raw_upload', 'clickhouse_schema', 'kafka_log_tail', 'clickhouse_log_tail', 'server_visibility')}), flush=True)
