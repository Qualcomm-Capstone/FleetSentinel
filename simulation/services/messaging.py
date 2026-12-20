"""Local MQTT and Kafka instances with disposable storage and per-run certificates."""
from contextlib import contextmanager
from pathlib import Path
import socket
import subprocess
import time
import uuid

from fleetsentinel_ingest.mqtt_runtime import Connection

ROOT = Path(__file__).resolve().parents[2]


def run(*args):
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT, timeout=60).strip()


def until(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError("MQTT condition did not become true")


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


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


@contextmanager
def broker(tmp_path):
    pki = tmp_path / "pki"
    run("bash", str(ROOT / "scripts/gen-mqtt-certs.sh"), str(pki), "vehicle-1", "vehicle-2")
    container = "fleet-mqtt-local-" + uuid.uuid4().hex[:12]
    # Explicit port binding keeps the endpoint stable across broker restart.
    port = free_port()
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


@contextmanager
def kafka():
    port = free_port()
    container = "fleet-kafka-local-" + uuid.uuid4().hex[:12]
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
