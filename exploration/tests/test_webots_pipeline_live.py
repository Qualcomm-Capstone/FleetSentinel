"""Opt-in Webots recordings -> real mTLS MQTT -> Kafka -> both Flink jobs -> ClickHouse.

Uses two free slots in the existing local Flink cluster and disposable MQTT,
Kafka and ClickHouse servers, with unique topics/groups/vehicle IDs.
Never cancels a pre-existing job or reads .env.
The default sources are the actual native capture/export produced by the demo.
"""
from collections import Counter
from contextlib import ExitStack
from http.client import HTTPException
import hashlib
import json
import math
import os
from pathlib import Path
import queue
import shutil
import socket
import threading
import time
import urllib.request
import uuid

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from mcap.reader import make_reader
from nuscenes.nuscenes import NuScenes
import pytest

from fleetsentinel_ingest.telemetry_codec import decode_protobuf, protobuf_bytes
from fleetsentinel_ingest.collection_policy import Collector, Policy
from fleetsentinel_ingest.fleet_replay import ReplayFeed, drained
from fleetsentinel_ingest.mqtt_bridge import Bridge
from fleetsentinel_ingest.mqtt_contract import Batch
from fleetsentinel_ingest.mqtt_runtime import EdgeRuntime, KafkaWriter
from fleetsentinel_ingest.nuscenes_source import ChannelSignal, extract_native_signals
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from tests.test_mqtt_integration import ROOT, connect, run

pytestmark = pytest.mark.skipif(os.environ.get("RUN_WEBOTS_PIPELINE_INTEGRATION") != "1",
                                reason="explicit real MQTT/Kafka/Flink/ClickHouse gate")


def eventually(predicate, timeout=90, description="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(.1)
    raise AssertionError(f"timed out waiting for {description}")


def http(url, *, body=None, method=None, headers=None):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as response:
        data = response.read()
    return json.loads(data) if data else {}


def flink(path, **kwargs):
    return http("http://localhost:8081/" + path, **kwargs)


def ch_rows(sql, port):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/", data=(sql + " FORMAT JSONEachRow").encode(),
                                 headers={"X-ClickHouse-User": "fleet", "X-ClickHouse-Key": "fleet"})
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return [json.loads(line) for line in response.read().splitlines()]
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"ClickHouse HTTP {exc.code}: {exc.read(8192).decode(errors='replace')}") from exc


def assert_float64_values(actual, expected):
    """Bound VALUES text parsing to one Float64 ULP; Float32 narrowing must fail."""
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys()
        return max((assert_float64_values(actual[k], v) for k, v in expected.items()), default=0)
    if isinstance(expected, list):
        assert len(actual) == len(expected)
        return max((assert_float64_values(a, b) for a, b in zip(actual, expected)), default=0)
    assert math.isfinite(actual) and math.isfinite(expected)
    error = abs(actual - expected) / math.ulp(expected)
    assert error <= 1, (actual, expected, error)
    return error


def load_sources(capture, dataset):
    result = json.loads((capture / "result.json").read_text())
    assert result["complete"] and result["source"] == "webots"
    rows, source_hashes = [], {}
    raw_bytes = 0
    for raw in result["raw_files"]:
        path = Path(raw).resolve()
        assert path.is_relative_to(capture.resolve()) and path.suffix == ".mcap"
        assert path.name not in source_hashes, f"duplicate capture filename: {path.name}"
        raw_bytes += path.stat().st_size
        with path.open("rb") as stream:
            source_hashes[path.name] = hashlib.file_digest(stream, "sha256").hexdigest()
            stream.seek(0)
            for _, channel, message in make_reader(stream).iter_messages(log_time_order=False):
                if not channel.topic.startswith("/signals/"):
                    continue
                row = json.loads(message.data)
                values = row["values_num"] | row["values_vec"] | row["values_str"]
                assert values["source"] == "webots"
                rows.append(ChannelSignal("", "", row["scene_id"], row["channel"], row["sensor_time"], values))
    rows.sort(key=lambda r: (r.sensor_time, r.channel))
    assert len(rows) == result["counts"]["signal"] > 0
    manifest = json.loads((dataset / "export-manifest.json").read_text())
    expected = {channel: manifest["source_topic_counts"]["/signals/" + channel]
                for channel in ("ego_pose", "ms_imu", "fleet_status")}
    assert all(count > 0 for count in expected.values())
    assert Counter(r.channel for r in rows) == expected
    nusc = NuScenes(version="v1.0-webots", dataroot=str(dataset), verbose=False)
    exported = extract_native_signals(nusc, nusc.scene[0], "source")
    assert len(exported) == expected["ego_pose"] and all(r.values["source"] == "webots" for r in exported)
    assert {r.scene_id for r in rows} == {result["scene_id"]}
    assert manifest["scene_id"] == result["scene_id"]
    return [rows, exported], {"run_id": result["run_id"], "scene_id": result["scene_id"],
                              "raw_sha256": source_hashes, "raw_bytes": raw_bytes}


def topic_snapshot(bootstrap, topic):
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "audit-" + uuid.uuid4().hex,
                         "enable.auto.commit": False})
    try:
        partition = TopicPartition(topic, 0)
        low, high = consumer.get_watermark_offsets(partition, timeout=10)
        consumer.assign([TopicPartition(topic, 0, low)])
        output = []
        deadline = time.monotonic() + 30
        while len(output) < high - low:
            assert time.monotonic() < deadline, f"snapshot incomplete: {topic}"
            msg = consumer.poll(.2)
            if msg is not None:
                assert not msg.error(), msg.error()
                output.append(msg)
        return output, high
    finally:
        consumer.close()


def job_metrics(job):
    values = {}
    for vertex in flink(f"jobs/{job}")["vertices"]:
        prefix = f"jobs/{job}/vertices/{vertex['id']}/subtasks/0/metrics"
        ids = [v["id"] for v in flink(prefix) if any(term in v["id"] for term in (
            "decode.", "dedup.", "alerts.", "numRestarts", "numRecordsIn", "numRecordsOut"))]
        if ids:
            from urllib.parse import quote
            result = flink(prefix + "?get=" + quote(",".join(ids)))
            values[vertex["name"]] = {r["id"]: r["value"] for r in result}
    return values


def cleanup_container(name, label, report, command=run):
    """A diagnostic timeout must not prevent removal of our own disposable server."""
    try:
        report[label + "_container_state"] = json.loads(command("docker", "inspect", name, "--format", "{{json .State}}"))
        report[label + "_log_tail"] = command("docker", "logs", "--tail", "20", name)
        if label == "clickhouse" and not report.get("passed"):
            report["clickhouse_error_tail"] = command("docker", "exec", name, "tail", "-c", "12000",
                "/var/log/clickhouse-server/clickhouse-server.err.log")
        if report[label + "_container_state"]["OOMKilled"]:
            report["passed"] = False
    except Exception as exc:
        report["cleanup_errors"].append(f"{label} diagnostics: {exc}")
    finally:
        try:
            command("docker", "rm", "-f", "-v", name)
        except Exception as exc:
            report["cleanup_errors"].append(f"{label} removal: {exc}")


def test_webots_signals_through_mqtt_kafka_flink_and_clickhouse(tmp_path):
    capture = Path(os.environ.get("WEBOTS_PIPELINE_CAPTURE", str(ROOT / "data/webots-export-capture")))
    dataset = Path(os.environ.get("WEBOTS_PIPELINE_DATASET", str(ROOT / "data/webots-nuscenes-export")))
    sources, provenance = load_sources(capture, dataset)
    fleet_count = int(os.environ.get("WEBOTS_LOAD_VEHICLES", "0"))
    assert fleet_count == 0 or 2 <= fleet_count <= 64, "bounded local load gate supports 2..64 vehicles"
    if fleet_count:
        sources = [sources[0]] * fleet_count
    jar = ROOT / "flink-pipeline/build/libs/flink-pipeline-0.1.0.jar"
    assert jar.is_file(), "build current sources with ./gradlew :flink-pipeline:shadowJar"
    run_id = uuid.uuid4().hex[:12]
    evidence_dir = ROOT / ("data/webots-fleet-load" if fleet_count else "data/webots-pipeline-validation") / run_id
    evidence_dir.mkdir(parents=True)
    report = dict(run_id=run_id, passed=False, source=provenance, scope="signal pipeline; raw sensors remain in MCAP",
                  infrastructure="isolated MQTT/Kafka/ClickHouse; shared local Flink free slots; RF=1")
    if fleet_count:
        from tests.webots_fleet_load_support import seal_plan
        report["load_plan"] = seal_plan(evidence_dir, fleet_count, provenance)
        report["scope"] = "concurrent real signal replay and original MCAP uploads; finite fleet burst"
    def save_report():
        (evidence_dir / "result.json").write_text(json.dumps(report, indent=2, allow_nan=False))
    save_report()
    print(f"PIPELINE_EVIDENCE={evidence_dir}", flush=True)
    before = [j for j in flink("jobs/overview")["jobs"] if j["state"] == "RUNNING"]
    assert flink("overview")["slots-available"] >= 2, "two unused Flink slots required"
    report["existing_jobs_before"] = [{k: j[k] for k in ("jid", "state")} for j in before]
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        kafka_port = sock.getsockname()[1]
    bootstrap = f"127.0.0.1:{kafka_port}"
    kafka_container = "fleet-webots-kafka-" + run_id
    ch_container = "fleet-webots-clickhouse-" + run_id
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        ch_port = sock.getsockname()[1]
    admin = AdminClient({"bootstrap.servers": bootstrap})
    topics = {kind: f"webots-{run_id}.{kind}" for kind in ("records", "alerts", "dlq")}
    vehicles = [f"vehicle-webots-{run_id}-{suffix}" for suffix in ("raw", "export")]
    if fleet_count:
        vehicles = [f"vehicle-webots-{run_id}-{i:02d}" for i in range(fleet_count)]
    warmup_vehicle = f"vehicle-webots-{run_id}-warmup"
    groups = {role: f"webots-{run_id}-{role}" for role in ("storage", "alerts")}
    report.update(topics=topics, vehicles=vehicles, groups=groups)
    jobs, uploaded, container, created_topics = {}, None, None, []
    kafka_started = False
    ch_started = False
    errors, wires = [], []
    stop = threading.Event()
    worker = None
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
            created_topics.append(name)
        boundary = "fleet" + run_id
        jar_bytes = jar.read_bytes()
        report["jar_sha256"] = hashlib.sha256(jar_bytes).hexdigest()
        payload = (f'--{boundary}\r\nContent-Disposition: form-data; name="jarfile"; filename="webots-{run_id}.jar"\r\n'
                   'Content-Type: application/java-archive\r\n\r\n').encode() + jar_bytes + f'\r\n--{boundary}--\r\n'.encode()
        uploaded = flink("jars/upload", body=payload, headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})["filename"].rsplit("/", 1)[-1]
        poses = [r.values for r in sources[0] if r.channel == "ego_pose"]
        # A test geofence crosses the actual trajectory. Sensor values are untouched.
        min_lon, max_lon = min(r["lon"] for r in poses), max(r["lon"] for r in poses)
        max_allowed = (min_lon + max_lon) / 2
        bounds = f"webots:fleet_sensors=37.55,37.58,{min_lon - .01},{max_allowed}"
        report["test_odd_bounds"] = bounds
        for role, cls in (("storage", "StoragePipeline"), ("alerts", "AlertPipeline")):
            args = ["--bootstrap", kafka_container + ":9092", "--topic", topics["records"],
                    "--group", groups[role], "--checkpoint-ms", "2000", "--dlq-topic", topics["dlq"]]
            args += (["--clickhouse", f"jdbc:ch://{ch_container}:8123/fleet", "--clickhouse-user", "fleet",
                      "--clickhouse-password", "fleet", "--batch-size", "50"] if role == "storage" else
                     ["--alert-topic", topics["alerts"], "--odd-bounds", bounds, "--odd-sustained-ms", "2000"])
            response = flink(f"jars/{uploaded}/run", body=json.dumps(dict(
                entryClass="io.fleetsentinel.pipeline." + cls, programArgsList=args, parallelism=1)).encode(),
                headers={"Content-Type": "application/json"})
            jobs[role] = response["jobid"]
        report["jobs"] = jobs
        save_report()
        def ready():
            for job in jobs.values():
                status = flink(f"jobs/{job}")
                assert status["state"] not in ("FAILED", "CANCELED"), status
                if status["state"] != "RUNNING" or any(v["status"] != "RUNNING" for v in status["vertices"]):
                    return False
                if flink(f"jobs/{job}/checkpoints")["counts"]["completed"] < 1:
                    return False
            return True
        eventually(ready, 120, "both real Flink jobs and first checkpoints")
        print("FLINK_READY=" + json.dumps(jobs), flush=True)
        config = tmp_path / "mqtt"
        config.mkdir()
        for name in ("mosquitto.conf", "acl"):
            shutil.copyfile(ROOT / "infra/mqtt" / name, config / name)
        run("bash", str(ROOT / "scripts/gen-mqtt-certs.sh"), str(config / "pki"), *vehicles, *([warmup_vehicle] if fleet_count else []))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        container = "fleet-webots-pipeline-" + run_id
        run("docker", "run", "-d", "--rm", "--name", container, "--memory", "64m",
            "--user", f"{os.getuid()}:{os.getgid()}", "-p", f"127.0.0.1:{port}:8883",
            "-v", f"{config}:/mosquitto/config:ro", "--tmpfs", "/mosquitto/data:mode=1777",
            "eclipse-mosquitto:2.0.22")
        broker = (port, config / "pki", container)
        with ExitStack() as resources:
            bridge_connection = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
            resources.callback(bridge_connection.close)
            writer = KafkaWriter(bootstrap)
            resources.callback(writer.close)
            bridge = Bridge(writer, bridge_connection.publish, topic=topics["records"])
            def receive(topic, payload):
                wires.append((topic, payload))
                bridge.receive(topic, payload)
            def work():
                try:
                    while not stop.wait(.003):
                        bridge_connection.drain(receive)
                        writer.poll()
                except BaseException as exc:
                    errors.append(repr(exc))
            worker = threading.Thread(target=work)
            worker.start()
            def finish_worker():
                stop.set()
                worker.join(timeout=5)
            resources.callback(finish_worker)
            fleet_load = None
            if fleet_count:
                from tests.webots_raw_pipeline_support import clip_services
                from tests.webots_fleet_load_support import FleetRawLoad
                service_report = report["raw_services"] = dict(passed=False, files=[], cleanup_errors=[])
                services = resources.enter_context(clip_services(broker=broker, bootstrap=bootstrap,
                    topic=topics["records"], vehicle=warmup_vehicle, tmp_path=tmp_path,
                    evidence_dir=evidence_dir, run_id=run_id, raw_report=service_report))
                fleet_load = FleetRawLoad(services=services, capture=capture, broker=broker,
                    evidence_dir=evidence_dir, report=report, ch_port=ch_port,
                    container_names=[kafka_container, ch_container, container,
                        "fleet-webots-validation-jobmanager-1", "fleet-webots-validation-taskmanager-1"])
                resources.callback(fleet_load.close)  # Also covers warmup/attachment failures.
                fleet_load.warmup(warmup_vehicle)
            runtimes, feeds, expected = [], [], {}
            for vehicle, rows in zip(vehicles, sources):
                store = resources.enter_context(TelemetryStore(evidence_dir / f"{vehicle}.sqlite", vehicle))
                connection = connect(broker, vehicle, [f"fleet/v1/{vehicle}/ack/+", f"fleet/v1/{vehicle}/command", f"fleet/v1/{vehicle}/clip/response"])
                resources.callback(connection.close)
                runtime = EdgeRuntime(Collector(store, Policy(channels=("ego_pose", "ms_imu", "fleet_status"))),
                                      connection, queue.Queue(maxsize=128))
                runtimes.append(runtime)
                if fleet_load:
                    fleet_load.attach(runtime)
            if fleet_load:
                resources.callback(fleet_load.close)
                fleet_load.jobs = dict(jobs)
                fleet_load.start()
            # Disk staging, server warmup and preflight precede the replay clock.
            epoch, mono = time.time_ns() // 1000, time.monotonic_ns() // 1000
            report["replay_epoch_us"] = epoch
            for i, (runtime, rows) in enumerate(zip(runtimes, sources)):
                delay = i * 50_000 if fleet_count else 0
                feeds.append(ReplayFeed(rows, runtime.samples, offset_us=0, epoch_us=epoch + delay, start_us=mono + delay))
            owner_threads = os.environ.get("WEBOTS_LOAD_OWNER_THREADS") == "1" and fleet_load is not None
            owners, owner_stop, owner_errors, owner_gaps = [], threading.Event(), [], {}
            def vehicle_tick(runtime, feed):
                feed.fill(time.monotonic_ns() // 1000)
                runtime.tick(time.time_ns() // 1_000_000, time.monotonic_ns() // 1_000_000)
                # This owner alone applies ACKs; observe the durable outbox before
                # its next tick can remove acknowledged records.
                with runtime.store.lock:
                    for seq, data in runtime.store.db.execute("SELECT seq,payload FROM outbox WHERE stream='status'"):
                        expected[runtime.store.vehicle_id, seq] = protobuf_bytes(data)
            def own(runtime, feed):
                last = time.monotonic()
                try:
                    while not owner_stop.wait(.02):
                        now = time.monotonic()
                        owner_gaps[runtime.store.vehicle_id] = max(owner_gaps.get(runtime.store.vehicle_id, 0), (now-last)*1000)
                        last = now
                        vehicle_tick(runtime, feed)
                except BaseException as exc:
                    owner_errors.append(repr(exc))
            def stop_owners():
                owner_stop.set()
                for owner in owners:
                    owner.join(timeout=10)
                    assert not owner.is_alive(), "vehicle owner did not stop"
                report["vehicle_owner_max_gap_ms"] = owner_gaps
            if owner_threads:
                for runtime, feed in zip(runtimes, feeds):
                    owner = threading.Thread(target=own, args=(runtime, feed), name=runtime.store.vehicle_id)
                    owners.append(owner)
                    owner.start()
                resources.callback(stop_owners)
            def tick():
                assert not errors and not owner_errors, (errors, owner_errors)
                if not owner_threads:
                    for runtime, feed in zip(runtimes, feeds):
                        vehicle_tick(runtime, feed)
                if fleet_load:
                    fleet_load.tick()
                return all(f.done and drained(r) for r, f in zip(runtimes, feeds))
            eventually(tick, 75, "finite replay and Kafka application ACKs")
            report["edge"] = []
            for runtime, feed, rows in zip(runtimes, feeds, sources):
                assert runtime.store.ring_count() == len(rows) == feed.enqueued
                assert runtime.store.pending() == 0
                selected = runtime.store.db.execute("SELECT next_seq FROM counters WHERE stream='status'").fetchone()[0]
                assert selected == len(rows), "the replay policy selects every source signal"
                assert selected == sum(v == runtime.store.vehicle_id for v, _ in expected)
                report["edge"].append(dict(vehicle=runtime.store.vehicle_id, source_rows=len(rows),
                    local_rows=runtime.store.ring_count(), selected_rows=selected, pending_ack=0,
                    max_schedule_lag_ms=feed.max_lag_us / 1000))
            print("REPLAY_DONE=" + json.dumps(report["edge"]), flush=True)
            if fleet_load:
                # Keep the MQTT owner pumping throughout uploads. Kafka snapshots
                # and a large value audit must never stall clip control replies.
                def uploads_done():
                    tick()
                    return fleet_load.tick()
                eventually(uploads_done, 480, "all concurrent original uploads and Kafka ACK receipts")
                if owner_threads:
                    stop_owners()
                    fleet_load.owner_gaps = list(owner_gaps.values())
            # Replay one acknowledged wire batch through the real broker, proving
            # Flink dedup rather than merely comparing unique input to unique output.
            duplicate_topic, duplicate_wire = next((t, p) for t, p in wires if vehicles[0] in t)
            duplicate = Batch.parse(duplicate_wire, duplicate_topic)
            before_wires = len(wires)
            runtimes[0].connection.publish(duplicate_topic, duplicate_wire)
            eventually(lambda: len(wires) > before_wires and not bridge.active, 30, "duplicate MQTT batch Kafka delivery")
            kafka_messages, end_offset = topic_snapshot(bootstrap, topics["records"])
            unique = {}
            signal_messages = []
            for message in kafka_messages:
                headers = {k: v.decode() for k, v in message.headers()}
                if fleet_count and headers.get("kind") != "RECORD_KIND_SIGNAL":
                    continue
                signal_messages.append(message)
                vehicle, seq = message.key().decode(), int(headers["seq"])
                assert headers["vehicle_id"] == vehicle and headers["stream_id"] == "status"
                assert message.value() == expected[vehicle, seq]
                assert headers["payload_format"] == "protobuf-v1"
                row = decode_protobuf("signal", message.value())
                unique[vehicle, headers["boot_id"], seq] = row
            assert len(unique) == len(expected)
            assert len(signal_messages) >= len(expected) + len(duplicate.records)
            report["kafka"] = dict(records=len(signal_messages), unique_records=len(unique),
                duplicate_records=len(signal_messages) - len(unique), end_offset=end_offset)
            ids = ",".join("'" + v + "'" for v in vehicles)
            where = f"vehicle_id IN ({ids})"
            stored = []
            def storage_done():
                nonlocal stored
                stored = ch_rows("SELECT vehicle_id,boot_id,seq,scene_id,channel,toUnixTimestamp64Micro(sensor_time) AS sensor_us,"
                    "toUnixTimestamp64Micro(log_time) AS log_us,values_num,values_vec,values_str,lat,lon "
                    f"FROM fleet.signals WHERE {where}", ch_port)
                return len(stored) == len(unique)
            eventually(storage_done, 90, "ClickHouse FINAL count equals durable unique Kafka records")
            max_float64_ulp_error = 0
            for actual in stored:
                wanted = unique[actual["vehicle_id"], actual["boot_id"], int(actual["seq"])]
                for field in ("scene_id", "channel", "values_str"):
                    assert actual[field] == wanted[field], (field, actual, wanted)
                for field in ("values_num", "values_vec"):
                    max_float64_ulp_error = max(max_float64_ulp_error,
                        assert_float64_values(actual[field], wanted[field]))
                for column, field in (("sensor_us", "sensor_time"), ("log_us", "log_time")):
                    assert int(actual[column]) == wanted[field]
                assert actual["values_str"]["source"] == "webots"
                if actual["channel"] == "ego_pose":
                    for field in ("lat", "lon"):
                        max_float64_ulp_error = max(max_float64_ulp_error,
                            assert_float64_values(actual[field], wanted["values_num"][field]))
                    assert 37.56 < actual["lat"] < 37.57 and 126.97 < actual["lon"] < 126.99
                else:
                    assert actual["lat"] is None and actual["lon"] is None
            report["clickhouse"] = dict(final_rows=len(stored), all_values_match_within_float64_roundoff=True,
                max_float64_ulp_error=max_float64_ulp_error, float64_ulp_limit=1,
                channels=dict(Counter(r["channel"] for r in stored)),
                phases=dict(Counter(r["values_str"].get("scenario_phase", "export_pose") for r in stored)))
            assert {r["values_str"].get("scenario_phase") for r in stored if r["vehicle_id"] == vehicles[0]} == {"drive", "brake", "resume"}
            (evidence_dir / "stored.json").write_text(json.dumps(stored, indent=2))
            if fleet_load:
                final_messages, end_offset = topic_snapshot(bootstrap, topics["records"])
                load_valid = fleet_load.verify(final_messages, feeds, len(unique))
                report["load_valid"] = load_valid
                service_report["storage_verified"] = True
                service_report["passed"] = True
                report["kafka"].update(total_records_with_segments_and_warmup=len(final_messages), end_offset=end_offset)
                save_report()
            elif os.environ.get("RUN_WEBOTS_RAW_UPLOAD") == "1":
                from tests.webots_raw_pipeline_support import validate_raw_pipeline, validate_references
                report["scope"] = "signals and original Webots MCAP via MQTT control/HTTPS upload/Kafka/Flink/ClickHouse"
                runtimes[0].connection.close()
                raw_report = validate_raw_pipeline(capture=capture, broker=broker, bootstrap=bootstrap,
                    topic=topics["records"], vehicle=vehicles[0], tmp_path=tmp_path,
                    evidence_dir=evidence_dir, run_id=run_id, report=report)
                final_messages, end_offset = topic_snapshot(bootstrap, topics["records"])
                validate_references(raw_report, final_messages, ch_port, vehicles[0], evidence_dir)
                report["kafka"].update(total_records_with_segments=len(final_messages), end_offset=end_offset)
                save_report()
            report["committed_offsets"] = {}
            for role, group in groups.items():
                observer = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False})
                try:
                    def committed():
                        offset = observer.committed([TopicPartition(topics["records"], 0)], timeout=5)[0].offset
                        report["committed_offsets"][role] = offset
                        return offset == end_offset
                    eventually(committed, 60, role + " checkpoint-committed Kafka offset")
                finally:
                    observer.close()
            dlq, _ = topic_snapshot(bootstrap, topics["dlq"])
            assert not dlq, [m.value().decode() for m in dlq]
            alerts, _ = topic_snapshot(bootstrap, topics["alerts"])
            events = [json.loads(m.value()) for m in alerts]
            for vehicle in vehicles:
                kinds = Counter(e["type"] for e in events if e["vehicleId"] == vehicle)
                assert kinds["ODD_EXITED"] == 1 and kinds["ODD_SUSTAINED"] == 1, kinds
                assert kinds["SENSOR_FAULT"] == kinds["UNPLANNED_STOP"] == 0, kinds
            assert len({e["eventId"] for e in events}) == len(events)
            report["alerts"] = events
            report["dlq_records"] = 0
            report["flink"] = {}
            for role, job in jobs.items():
                checkpoint = flink(f"jobs/{job}/checkpoints")
                exceptions = flink(f"jobs/{job}/exceptions")
                # REST metric fetches are asynchronous. A long HTTPS transfer
                # can leave this first snapshot without the operator counters.
                # Missing counters are not zero: wait for all required counters
                # and still fail if the collector never supplies them.
                metrics, flat, snapshots = {}, {}, []
                required = ("dedup.duplicate", "decode.parse_failed", "decode.rule_failed", "decode.geo_failed")
                def metrics_ready():
                    nonlocal metrics, flat
                    metrics = job_metrics(job)
                    flat = {k: float(v) for group in metrics.values() for k, v in group.items()}
                    present = {suffix: any(k.endswith(suffix) for k in flat) for suffix in required}
                    if not snapshots or snapshots[-1] != present:
                        snapshots.append(present)
                    return all(present.values()) and sum(v for k, v in flat.items() if k.endswith("dedup.duplicate")) >= len(duplicate.records)
                eventually(metrics_ready, 30, role + " complete operator metric snapshot")
                assert checkpoint["counts"]["completed"] > 0 and checkpoint["counts"]["failed"] == 0, checkpoint
                assert not exceptions.get("root-exception") and not exceptions.get("exceptionHistory", {}).get("entries"), exceptions
                assert sum(v for k, v in flat.items() if k.endswith("dedup.duplicate")) >= len(duplicate.records), flat
                assert all(v == 0 for k, v in flat.items() if k.endswith(("decode.parse_failed", "decode.rule_failed", "decode.geo_failed"))), flat
                report["flink"][role] = dict(state=flink(f"jobs/{job}")["state"],
                    checkpoints=checkpoint["counts"], metrics=metrics, metric_availability=snapshots, exceptions=exceptions)
            if fleet_count:
                assert report["load_valid"], report["fleet_load"]["measurements"]
            report["passed"] = True
            save_report()
    except BaseException as exc:
        report["passed"] = False
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        stop.set()
        if worker:
            worker.join(timeout=5)
        report["cleanup_errors"] = []
        for role, job in jobs.items():
            if not report["passed"]:
                try:
                    report.setdefault("failure_diagnostics", {})[role] = dict(
                        job=flink(f"jobs/{job}"), exceptions=flink(f"jobs/{job}/exceptions"))
                except Exception as exc:
                    report["cleanup_errors"].append(f"job {job} diagnostics: {exc}")
            try:
                flink(f"jobs/{job}?mode=cancel", method="PATCH")
                eventually(lambda: flink(f"jobs/{job}")["state"] in ("CANCELED", "FAILED", "FINISHED"), 30, "test job cancellation")
            except Exception as exc:
                report["cleanup_errors"].append(f"job {job}: {exc}")
        if uploaded:
            try:
                flink(f"jars/{uploaded}", method="DELETE")
            except Exception as exc:
                report["cleanup_errors"].append(f"jar: {exc}")
        if container:
            cleanup_container(container, "mqtt", report)
        try:
            for name, future in admin.delete_topics(created_topics).items() if created_topics else []:
                try:
                    future.result(30)
                except Exception as exc:
                    report["cleanup_errors"].append(f"topic {name}: {exc}")
        except Exception as exc:
            report["cleanup_errors"].append(f"topic cleanup: {exc}")
        if kafka_started:
            cleanup_container(kafka_container, "kafka", report)
        if ch_started:
            cleanup_container(ch_container, "clickhouse", report)
        after = {}
        try:
            after = {j["jid"]: j["state"] for j in flink("jobs/overview")["jobs"]}
        except Exception as exc:
            report["cleanup_errors"].append(f"final Flink status: {exc}")
        report["existing_jobs_after"] = {j["jid"]: after.get(j["jid"]) for j in before}
        report["passed"] = report["passed"] and not report["cleanup_errors"] and all(
            report["existing_jobs_after"][j["jid"]] == j["state"] for j in before)
        save_report()
    assert not report["cleanup_errors"], report["cleanup_errors"]
    assert all(report["existing_jobs_after"][j["jid"]] == j["state"] for j in before)
    print("WEBOTS_PIPELINE_PASSED=" + str(evidence_dir / "result.json"), flush=True)
