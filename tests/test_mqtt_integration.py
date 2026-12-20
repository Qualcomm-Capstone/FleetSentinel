"""Explicit integration gate: RUN_MQTT_INTEGRATION=1 pytest -q tests/test_mqtt_integration.py.

Starts an isolated mTLS EMQX container with repository ACLs and ephemeral PKI.
Kafka completion is controlled here to inject ACK loss/failure deterministically.
No existing containers, volumes, credentials or .env files are used.
"""
import json
import os
import queue
from pathlib import Path
import re
import socket
import ssl
import subprocess
import time
import uuid

import pytest
import paho.mqtt.client as mqtt

from tests.telemetry_fixtures import signal_payload
from fleetsentinel_ingest.collection_policy import Collector, Policy
from fleetsentinel_ingest.transmission import TransmissionScheduler
from tests.reference_bridge import Bridge
from fleetsentinel_ingest.mqtt_contract import PROTOBUF_MAGIC, canonical
from fleetsentinel_ingest.mqtt_runtime import Connection, EdgePump, EdgeRuntime, edge_receive
from tests.reference_bridge import KafkaWriter
from fleetsentinel_ingest.telemetry_store import TelemetryStore

pytestmark = pytest.mark.skipif(os.environ.get("RUN_MQTT_INTEGRATION") != "1",
                                reason="explicit Docker integration gate")
ROOT = Path(__file__).resolve().parents[1]


def run(*args):
    # A wedged Docker daemon must fail the gate instead of hanging fixture cleanup.
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT, timeout=60).strip()


def until(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError("MQTT condition did not become true")


def start_broker(pki, container, port):
    tls = pki.parent / "broker-tls"
    run("bash", str(ROOT / "scripts/prepare-mqtt-broker-pki.sh"), str(pki), str(tls))
    config = ROOT / "infra/mqtt"
    return run("docker", "run", "-d", "--rm", "--name", container, "--memory", "768m",
        "-e", "EMQX_NODE__NAME=emqx@127.0.0.1",
        "-e", "ERL_AFLAGS=-kernel inet_dist_use_interface {127,0,0,1}",
        "-p", f"127.0.0.1:{port}:8883",
        "-v", f"{config / 'emqx.conf'}:/opt/emqx/etc/emqx.conf:ro",
        "-v", f"{config / 'acl.conf'}:/opt/emqx/policy/acl.conf:ro",
        *[item for name in ("ca.crt", "server.crt", "server.key")
          for item in ("-v", f"{tls / name}:/opt/emqx/tls/{name}:ro")], "emqx:5.8.8")


@pytest.fixture
def broker(tmp_path):
    pki = tmp_path / "pki"
    run("bash", str(ROOT / "scripts/gen-mqtt-certs.sh"), str(pki), "vehicle-1", "vehicle-2")
    container = "fleet-mqtt-test-" + uuid.uuid4().hex[:12]
    # Explicit port binding keeps the endpoint stable across broker restart.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    start_broker(pki, container, port)
    try:
        # EMQX can accept TLS connections before its authorization sources are ready.
        until(lambda: "is running now!" in run("docker", "logs", container), timeout=45)
        yield port, pki, container
    finally:
        try:
            run("docker", "stop", "--time", "5", container)
        except subprocess.CalledProcessError as error:
            if "No such container" not in error.output:
                raise


def connect(broker, name, topics):
    port, pki, _ = broker
    connection = Connection(name, "localhost", port, pki / "ca.crt", pki / f"{name}.crt",
                            pki / f"{name}.key", topics)
    connection.start()
    try:
        until(connection.client.is_connected, timeout=45)
    except AssertionError:
        connection.close()
        raise AssertionError(run("docker", "logs", broker[2])) from None
    # Wait for broker subscription acknowledgement rather than assuming connect == ready.
    subscribed = []
    connection.client.on_subscribe = lambda _c, _u, _m, codes, _p: subscribed.extend(codes)
    for topic in topics:
        connection.client.subscribe(topic, 1)
    until(lambda: len(subscribed) >= len(topics))
    assert all(not reason.is_failure for reason in subscribed), subscribed
    return connection


def test_certificate_identity_isolated_and_offline_session_resumed(broker):
    port, pki, container = broker
    operator = connect(broker, "command-service", [])
    clients = []
    topic = "fleet/v1/vehicle-1/command"

    def session(cert, requested_id):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=requested_id, protocol=mqtt.MQTTv5)
        client.username_pw_set("vehicle-1")
        client.tls_set(str(pki / "ca.crt"), str(pki / f"{cert}.crt"), str(pki / f"{cert}.key"))
        connected, subscribed, published, messages = (queue.Queue() for _ in range(4))
        client.on_connect = lambda _c, _u, flags, reason, _p: connected.put((reason, flags.session_present))
        client.on_subscribe = lambda _c, _u, _m, codes, _p: subscribed.put(codes)
        client.on_publish = lambda _c, _u, _m, reason, _p: published.put(reason)
        client.on_message = lambda _c, _u, message: messages.put((message.topic, message.payload))
        props = mqtt.Properties(mqtt.PacketTypes.CONNECT)
        props.SessionExpiryInterval = 3600
        client.connect_async("localhost", port, clean_start=False, properties=props)
        client.loop_start()
        clients.append(client)
        reason, resumed = connected.get(timeout=45)
        assert not reason.is_failure
        return client, resumed, subscribed, published, messages

    def disconnect(client):
        client.disconnect()
        client.loop_stop()

    try:
        tls = ssl.create_default_context(cafile=str(pki / "ca.crt"))
        tls.maximum_version = ssl.TLSVersion.TLSv1_2
        with socket.create_connection(("localhost", port), timeout=5) as sock:
            with pytest.raises(ssl.SSLError):
                tls.wrap_socket(sock, server_hostname="localhost")

        vehicle, resumed, grants, _, _ = session("vehicle-1", "initial-id")
        assert not resumed
        vehicle.subscribe([(topic, 1), ("fleet/v1/vehicle-2/command", 1), ("fleet/v1/+/command", 1)])
        assert [code.is_failure for code in grants.get(timeout=5)] == [False, True, True]

        impostor, resumed, grants, acks, messages = session("vehicle-2", "initial-id")
        assert not resumed and vehicle.is_connected()
        impostor.subscribe(topic, qos=1)
        assert grants.get(timeout=5)[0].is_failure
        impostor.publish("fleet/v1/vehicle-1/up/event", b"forged", qos=1)
        assert acks.get(timeout=5).is_failure
        assert messages.empty()
        disconnect(impostor)

        disconnect(vehicle)
        queued = operator.client.publish(topic, b"while offline", qos=1, retain=False)
        queued.wait_for_publish(timeout=5)
        assert queued.is_published()
        vehicle, resumed, _, _, received = session("vehicle-1", "different-id")
        assert resumed
        assert received.get(timeout=5) == (topic, b"while offline")

        disconnect(vehicle)
        queued = operator.client.publish(topic, b"before broker restart", qos=1, retain=False)
        queued.wait_for_publish(timeout=5)
        assert queued.is_published()
        run("docker", "restart", "--time", "10", container)
        _, resumed, _, _, received = session("vehicle-1", "after-restart-id")
        assert resumed
        assert received.get(timeout=10) == (topic, b"before broker restart")
    finally:
        for client in reversed(clients):
            disconnect(client)
        operator.close()


def test_mtls_acl_kafka_ack_loss_restart_and_downlink(broker, tmp_path):
    bridge_connection = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
    edge = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/ack/+", "fleet/v1/vehicle-1/command"])
    operator = connect(broker, "command-service", ["fleet/v1/+/reported"])
    store = TelemetryStore(tmp_path / "edge.sqlite", "vehicle-1")
    try:
        writes = []
        class Kafka:
            def send(self, topic, key, payload, headers, completed):
                writes.append((payload, headers, completed))
        bridge = Bridge(Kafka(), bridge_connection.publish)
        pump = EdgePump(store, edge.publish, retry_ms=100)
        store.enqueue("event", "signal", signal_payload(b"test-protobuf"), 1000)
        pump.tick(1000)
        until(lambda: (bridge_connection.drain(bridge.receive), len(writes) == 1)[1])
        assert store.pending() == 1  # MQTT delivery alone does not release the record.
        # Simulate Kafka failure, retry, then a lost application ACK and edge restart.
        writes[0][-1](RuntimeError("Kafka failed"))
        pump.tick(1200)
        until(lambda: (bridge_connection.drain(bridge.receive), len(writes) == 2)[1])
        writes[-1][-1](None)
        until(lambda: not edge.messages.empty())
        edge.messages.get_nowait()  # fault injection: discard ACK before edge SQLite commit
        before = store.batch("event").wire()
        store.close()
        store = TelemetryStore(tmp_path / "edge.sqlite", "vehicle-1")
        assert store.batch("event").wire() == before
        pump = EdgePump(store, edge.publish)
        pump.tick(2000)
        until(lambda: (bridge_connection.drain(bridge.receive), len(writes) == 3)[1])
        assert writes[1][1] == writes[2][1]
        writes[-1][-1](None)
        until(lambda: (edge.drain(pump.receive), store.pending() == 0)[1])

        # Certificate identity must not publish another vehicle's topic or storage ACK.
        denied = []
        edge.client.on_publish = lambda c, u, mid, reason, props: denied.append(reason)
        edge.publish("fleet/v1/vehicle-2/up/event", b"forged")
        edge.publish("fleet/v1/vehicle-1/ack/event", b"forged")
        until(lambda: len(denied) >= 2)
        assert all(reason.is_failure for reason in denied[-2:])

        now = int(time.time() * 1000)
        command = dict(command_id="focus-1", vehicle_id="vehicle-1", type="collection_policy", version=1,
                       expires_at_ms=now + 5000,
                       policy=dict(normal_ms=10000, min_ms=1000, focus_ms=1000, focus_until_ms=now + 4000))
        collector = Collector(store)
        operator.publish("fleet/v1/vehicle-1/command", canonical(command))
        until(lambda: (edge.drain(lambda t, p: edge_receive(collector, pump, edge, t, p)),
                       collector.policy.version == 1)[1])
        reports = []
        until(lambda: (operator.drain(lambda t, p: reports.append(json.loads(p))), bool(reports))[1])
        assert reports[0]["status"] == "applied"
        # Transport disconnect/reconnect must resubscribe and preserve persistent edge data.
        edge.close()
        edge = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/ack/+", "fleet/v1/vehicle-1/command"])
        operator.publish("fleet/v1/vehicle-1/command", canonical(command))
        until(lambda: (edge.drain(lambda t, p: edge_receive(collector, pump, edge, t, p)),
                       not operator.messages.empty())[1])
        # Broker restart: edge outbox, not broker persistence, is the upload source of truth.
        run("docker", "restart", "--time", "2", broker[2])
        assert int(run("docker", "port", broker[2], "8883/tcp").rsplit(":", 1)[1]) == broker[0], "test broker endpoint changed on restart"
        store.enqueue("event", "signal", signal_payload(b"after-broker-restart"), int(time.time() * 1000))
        pump = EdgePump(store, edge.publish, retry_ms=100)
        next_completion = len(writes)
        def recovered():
            nonlocal next_completion
            try:
                pump.tick(int(time.monotonic() * 1000))
                bridge_connection.drain(bridge.receive)
                while next_completion < len(writes):
                    writes[next_completion][-1](None)
                    next_completion += 1
                edge.drain(pump.receive)
            except ConnectionError:
                pass
            return store.pending() == 0
        until(recovered, timeout=20)
    finally:
        store.close()
        edge.close()
        bridge_connection.close()
        operator.close()


def test_focus_anomaly_capacity_and_invalid_command_over_real_mqtt(broker, tmp_path):
    bridge_connection = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
    edge = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/ack/+", "fleet/v1/vehicle-1/command"])
    operator = connect(broker, "command-service", ["fleet/v1/+/reported"])
    store = TelemetryStore(tmp_path / "pressured.sqlite", "vehicle-1", max_pending_bytes=80)
    try:
        writes, reports = [], []
        class Kafka:
            def send(self, topic, key, payload, headers, completed):
                writes.append(completed)
        bridge = Bridge(Kafka(), bridge_connection.publish)
        collector = Collector(store)
        samples = queue.Queue(maxsize=128)
        runtime = EdgeRuntime(collector, edge, samples)
        now = int(time.time() * 1000)
        focus_until = now + 60000
        operator.publish("fleet/v1/vehicle-1/command", canonical(dict(
            command_id="focus", vehicle_id="vehicle-1", type="collection_policy", version=1,
            expires_at_ms=now + 90000, policy={"focus_until_ms": focus_until, "delivery_mode": "sampled"})))

        def tick():
            runtime.tick(int(time.time() * 1000), int(time.monotonic() * 1000))
            bridge_connection.drain(bridge.receive)
            operator.drain(lambda topic, payload: reports.append(json.loads(payload)))

        until(lambda: (tick(), collector.policy.version == 1)[1])
        signal = dict(scene_id="test", channel="ms_imu", sensor_time=now * 1000, log_time=now * 1000,
                      values_num={"speed_mps": 1.0}, values_vec={}, values_str={})
        samples.put(json.dumps({"signal": signal, "anomaly": True}))
        samples.put(json.dumps(signal | {"channel": "ego_pose"}))
        until(lambda: (tick(), runtime.blocked and bool(writes))[1])
        assert collector.policy.focus_until_ms == focus_until
        assert store.pending("history") + store.deferred_history() == 1

        # No application ACK yet: commands must still work while admission is paused.
        for command in (
            dict(command_id="bad", type="collection_policy", version=2, policy={"thresholds": []}),
            dict(command_id="diagnostic", type="diagnostic"),
        ):
            operator.publish("fleet/v1/vehicle-1/command", canonical(command | {
                "vehicle_id": "vehicle-1", "expires_at_ms": now + 90000}))
        until(lambda: (tick(), {r["command_id"] for r in reports} >= {"bad", "diagnostic"})[1])
        results = {r["command_id"]: r["status"] for r in reports}
        assert results["bad"] == "rejected"
        assert results["diagnostic"] == "applied"
        assert collector.policy.version == 1
        completed = 0
        def recovered():
            nonlocal completed
            tick()
            while completed < len(writes):
                writes[completed](None)
                completed += 1
            return samples.empty() and not runtime.pending and store.pending() == store.deferred_history() == store.scheduled() == 0
        until(recovered)
        assert not runtime.blocked
        assert store.ring_count() == 2
    finally:
        store.close()
        edge.close()
        bridge_connection.close()
        operator.close()


@pytest.fixture
def kafka():
    # A fresh single-node Kafka is enough for the wire contract, not a durability/HA claim.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    container = "fleet-kafka-test-" + uuid.uuid4().hex[:12]
    run("docker", "run", "-d", "--rm", "--name", container,
        "-p", f"127.0.0.1:{port}:9092",
        "-e", "KAFKA_NODE_ID=1", "-e", "KAFKA_PROCESS_ROLES=broker,controller",
        "-e", "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
        "-e", f"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:{port}",
        "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
        "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
        "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
        "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
        "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
        "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0", "apache/kafka:4.0.0")
    try:
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient({"bootstrap.servers": f"localhost:{port}"})
        def ready():
            try:
                return bool(admin.list_topics(timeout=1).brokers)
            except Exception:
                return False
        until(ready, timeout=60)
        admin.create_topics([NewTopic("telemetry.records", num_partitions=1, replication_factor=1)])["telemetry.records"].result(15)
        yield f"localhost:{port}"
    finally:
        run("docker", "stop", "--time", "2", container)


def test_real_kafka_delivery_receipt_and_payload_contract(broker, kafka, tmp_path):
    from confluent_kafka import Consumer
    from fleetsentinel_ingest.telemetry_codec import decode_protobuf
    edge = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/ack/+"])
    bridge_connection = connect(broker, "bridge", ["$share/ingestion/fleet/v1/+/up/+"])
    writer = KafkaWriter(kafka)
    consumer = Consumer({"bootstrap.servers": kafka, "group.id": uuid.uuid4().hex,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe(["telemetry.records"])
    try:
        with TelemetryStore(tmp_path / "edge.sqlite", "vehicle-1") as store:
            now = int(time.time() * 1000)
            row = dict(scene_id="test", channel="fleet_status", sensor_time=now * 1000,
                       log_time=now * 1000, values_num={"speed_mps": 3.0}, values_vec={}, values_str={})
            collector = Collector(store, Policy(normal_ms=10000))
            collector.observe(row, now_ms=now)
            TransmissionScheduler(collector).tick(now + 10001)
            assert store.batch("status").wire().startswith(PROTOBUF_MAGIC)
            pump = EdgePump(store, edge.publish)
            bridge = Bridge(writer, bridge_connection.publish)
            pump.tick(now)
            def delivered():
                bridge_connection.drain(bridge.receive)
                writer.poll()
                edge.drain(pump.receive)
                return store.pending() == 0
            until(delivered)
            received = []
            def consume():
                record = consumer.poll(0.1)
                if record is not None and not record.error():
                    received.append(record)
                return bool(received)
            until(consume)
            record = received[0]
            headers = dict(record.headers())
            assert record.key() == b"vehicle-1"
            assert headers["kind"] == b"RECORD_KIND_SIGNAL"
            assert headers["stream_id"] == b"status"
            assert headers["report_interval_ms"] == b"10000"
            assert headers["payload_format"] == b"protobuf-v1"
            decoded = decode_protobuf("signal", record.value())
            assert decoded["values_num"]["speed_mps"] == 3.0
    finally:
        consumer.close()
        writer.close()
        edge.close()
        bridge_connection.close()


def test_clickhouse_roster_ignores_late_history_and_preserves_zero_coordinate():
    # Execute the API's actual SQL, not a second hand-maintained copy of its aggregation.
    source = (ROOT / "backend/service-api/src/main/java/io/fleetsentinel/api/query/TelemetrySql.java").read_text()
    query = re.search(r'String VEHICLES = """(.*?)"""', source, re.S)[1]
    setup = """
    CREATE DATABASE fleet;
    CREATE TABLE fleet.signals (vehicle_id String, scene_id String, boot_id String, seq UInt64,
       sensor_time DateTime64(6, 'UTC'), lat Nullable(Float64), lon Nullable(Float64), values_str Map(String,String)) ENGINE=Memory;
    INSERT INTO fleet.signals VALUES
      ('v1','new','live',1,'2026-10-26 12:00:00',0,127,{'location':'current'}),
      ('v1','new','history',1,'2026-10-26 11:00:00',20,30,{'location':'past'}),
      ('v1','old','history',2,'2026-10-25 12:00:00',40,50,{'location':'older'}),
      ('v2','none','live',1,'2026-10-26 12:00:00',NULL,NULL,{});
    """
    result = subprocess.run(["docker", "run", "--rm", "-i", "--network", "none", "--entrypoint", "clickhouse",
                             "clickhouse:26.3", "local", "--multiquery"],
                            input=setup + query + " FORMAT JSONEachRow;", text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, result.stderr
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    assert rows[0]["last_lat"] == 0 and rows[0]["last_lon"] == 127
    assert rows[0]["location"] == "current" and rows[0]["scene_id"] == "new"
    assert rows[1]["last_lat"] is None and rows[1]["last_lon"] is None


def test_spring_ingestion_contract_and_replay(broker, kafka, tmp_path):
    import urllib.request
    from confluent_kafka import Consumer
    from fleetsentinel_ingest.mqtt_contract import Batch, Record, ack_for
    from tests.spring_ingestion import ingestion
    edge = connect(broker, "vehicle-1", ["fleet/v1/vehicle-1/ack/+"])
    consumer = Consumer({"bootstrap.servers": kafka, "group.id": uuid.uuid4().hex,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe(["telemetry.records"])
    try:
        batch = Batch.create("vehicle-1", "boot-1", "status", [
            Record(i, "signal", signal_payload(b"sample")) for i in (7, 8)])
        receipts = []
        def received():
            edge.drain(lambda topic, payload: receipts.append((topic, payload)))
            return bool(receipts)
        for _ in range(2):
            with ingestion(broker, kafka, tmp_path) as url:
                receipts.clear()
                edge.publish(batch.topic(), batch.wire())
                until(received, timeout=30)
                assert receipts == [("fleet/v1/vehicle-1/ack/status", canonical(ack_for(batch)))]
                for seq in (7, 8):
                    item = consumer.poll(15)
                    assert item and not item.error() and item.key() == b"vehicle-1"
                    headers = dict(item.headers())
                    assert headers["seq"] == str(seq).encode()
                    assert headers["boot_id"] == str(uuid.uuid5(uuid.NAMESPACE_URL,
                        "fleet:v1:vehicle-1:boot-1:status")).encode()
                    assert headers["source_boot_id"] == b"boot-1"
                    assert headers["stream_id"] == b"status"
                with urllib.request.urlopen(url + "/metrics") as metrics:
                    assert b"fleet_bridge_delivery_seconds_count 2" in metrics.read()
    finally:
        edge.close()
        consumer.close()
