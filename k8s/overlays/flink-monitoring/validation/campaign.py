"""Produce known inputs and compare Kafka alert order and ClickHouse FINAL keys."""

import argparse
import json
import math
import os
import time
import urllib.request
import uuid
from collections import Counter, defaultdict
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from ingest_pb2 import VehicleSignal

BROKER = os.environ["KAFKA_BOOTSTRAP"]
TOPIC = os.environ["KAFKA_TOPIC_ALERTS"]
TYPES = ("ODD_EXITED", "ODD_RETURNED")
DELAY = Path("/tmp/insert-delay")


def stored(run):
    sql = f"SELECT vehicle_id, seq FROM fleet.signals_raw FINAL WHERE boot_id='{run}' FORMAT TabSeparated"
    req = urllib.request.Request(
        os.environ["CLICKHOUSE_HTTP_URL"],
        sql.encode(),
        {
            "X-ClickHouse-User": os.environ["CH_USER"],
            "X-ClickHouse-Key": os.environ["CH_PASSWORD"].strip(),
        },
    )
    with urllib.request.urlopen(req, timeout=5) as response:
        return {
            (v, int(s))
            for v, s in (line.split("\t") for line in response.read().decode().splitlines())
        }


def main(mode, seconds, rate, signal_restart=False):
    run = uuid.uuid4().hex
    producer = Producer({"bootstrap.servers": BROKER, "client.id": "flink-validation"})
    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": run, "enable.auto.commit": False})
    partitions = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    starts = []
    for p in partitions:
        tp = TopicPartition(TOPIC, p)
        starts.append(TopicPartition(TOPIC, p, consumer.get_watermark_offsets(tp, timeout=5)[1]))
    consumer.assign(starts)
    expected, actual = defaultdict(list), defaultdict(list)
    keys, errors, detection_ms = set(), [], []

    def send(v, seq, signal, stream="status"):
        headers = {
            "vehicle_id": v,
            "boot_id": run,
            "source_boot_id": run,
            "seq": str(seq),
            "stream_id": stream,
            "report_interval_ms": "500",
            "payload_format": "protobuf-v1",
            "kind": "RECORD_KIND_SIGNAL",
        }
        producer.produce(
            os.environ["KAFKA_TOPIC_RECORDS"],
            value=signal.SerializeToString(),
            key=v,
            headers=headers,
            on_delivery=lambda err, msg: errors.append(str(err)) if err else None,
        )
        keys.add((v, seq))

    def read_events(timeout):
        for msg in consumer.consume(250, timeout=timeout):
            if msg.error():
                raise RuntimeError(msg.error())
            e = json.loads(msg.value())
            if e["bootId"] == run:
                actual[e["vehicleId"]].append((e["type"], e["sourceSeq"]))
                detection_ms.append(e["detectedAtMs"] - e["eventTimeMs"])

    later_exits = (20, 65) if mode == "restart" else (28, 61)
    later_returns = tuple(t + 1 for t in later_exits)
    started = time.time()
    origin = time.monotonic()
    max_lag_ms = 0.0
    vehicles = [run[:8] + "-" + str(i) for i in range(10)]
    try:
        for tick in range(seconds):
            if mode == "delay" and seconds // 3 <= tick < 2 * seconds // 3:
                DELAY.touch()
            if mode == "delay" and tick == 2 * seconds // 3:
                DELAY.unlink(missing_ok=True)
            if mode == "restart" and signal_restart and tick == 32:
                if producer.flush(3) or errors:
                    raise RuntimeError("Delivery failed before disruption")
                print("READY_FOR_RESTART", flush=True)
            start = time.time_ns() // 1000
            # One genuine in/out/in sequence per vehicle, followed by late, history and duplicate.
            for v in vehicles:
                if tick <= 7 or tick in later_exits or tick in later_returns:
                    ts = start + {3: -1_500_000, 6: -15_000_000, 7: 15_000_000}.get(tick, 0)
                    s = VehicleSignal(
                        scene_id="validation", channel="ego_pose", sensor_time=ts, log_time=ts
                    )
                    s.values_num.update(
                        {
                            "lat": 1.2985 if tick in (0, 2) or tick in later_returns else 1.31,
                            "lon": 103.7885,
                        }
                    )
                    s.values_str.update(
                        {
                            "source": "webots",
                            "coordinate_reference": "wgs84",
                            "location": "singapore-onenorth",
                        }
                    )
                    if tick != 5:
                        send(v, tick, s, "history" if tick == 4 else "status")
                    else:
                        send(v, 2, s)
                    if tick == 1 or tick in later_exits:
                        expected[v].append(("ODD_EXITED", tick))
                    if tick == 2 or tick in later_returns:
                        expected[v].append(("ODD_RETURNED", tick))
            for n in range(rate):
                due = origin + tick + n / rate
                remaining = due - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
                v = vehicles[n % len(vehicles)] + "-load"
                stamp = time.time_ns() // 1000
                s = VehicleSignal(
                    scene_id="validation",
                    channel="speed",
                    sensor_time=stamp,
                    log_time=stamp,
                )
                send(v, 1000000 + tick * rate + n, s)
                max_lag_ms = max(max_lag_ms, (time.monotonic() - due) * 1000)
            producer.poll(0)
            read_events(0)
            time.sleep(max(0, origin + tick + 1 - time.monotonic()))
        if producer.flush(15) or errors:
            raise RuntimeError(f"producer delivery failed: {errors[:1]}")
        deadline = time.monotonic() + 65
        rows = set()
        matched_since = None
        while time.monotonic() < deadline:
            read_events(0.25)
            rows = stored(run)
            if keys == rows and all(actual[v] == events for v, events in expected.items()):
                matched_since = matched_since or time.monotonic()
                if time.monotonic() - matched_since > 3:
                    break
            else:
                matched_since = None
            time.sleep(0.25)
    finally:
        if mode == "delay":
            DELAY.unlink(missing_ok=True)
        consumer.close()
    counts = lambda values: Counter((v, *e) for v, events in values.items() for e in events)
    exp, obs = counts(expected), counts(actual)
    missing = sum((exp - obs).values())
    unexpected = sum(n for e, n in obs.items() if e not in exp)
    duplicate = sum(max(0, n - 1) for n in obs.values())
    # Use the same 100 ms generator-lateness gate as the Compose campaign.
    valid = max_lag_ms <= 100
    passed = valid and actual == expected and keys == rows
    result = dict(
        run=run,
        scenario=mode,
        started=started,
        finished=time.time(),
        targetBackgroundRate=rate,
        backgroundRecords=seconds * rate,
        maxScheduleLagMs=max_lag_ms,
        valid=valid,
        passed=passed,
        stored=len(rows),
        expectedRows=len(keys),
        missing=missing,
        unexpected=unexpected,
        duplicate=duplicate,
        missingKeys=sorted(keys - rows)[:10],
        extraKeys=sorted(rows - keys)[:10],
        expected=dict(expected),
        actual=dict(actual),
    )
    lines = [
        f"fs_validation_last_{k} {result[k]}"
        for k in ("missing", "unexpected", "duplicate", "stored")
    ]
    lines.extend(
        [
            f"fs_validation_last_passed {int(passed)}",
            f"fs_validation_last_finished {result['finished']}",
        ]
    )
    for tag, events in (("expected", exp), ("actual", obs)):
        for kind in set(TYPES) | {e[1] for e in obs}:
            count = sum(n for e, n in events.items() if e[1] == kind)
            lines.append(f'fs_validation_last_events{{result="{tag}",type="{kind}"}} {count}')
    if detection_ms:
        result["detectionP95Ms"] = sorted(detection_ms)[math.ceil(len(detection_ms) * 0.95) - 1]
        lines.append(f"fs_validation_last_detection_ms {result['detectionP95Ms']}")
    tmp = Path("/tmp/validation.prom.new")
    tmp.write_text("\n".join(lines) + "\n")
    tmp.replace("/tmp/validation.prom")
    print(json.dumps(result), flush=True)
    return passed


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["steady", "delay", "restart"])
    parser.add_argument("--signal-restart", action="store_true")
    parser.add_argument("--seconds", type=int, default=75)
    parser.add_argument("--rate", type=int, default=600)
    args = parser.parse_args()
    if args.rate <= 0 or args.seconds < (67 if args.mode == "restart" else 63):
        parser.error("use a positive rate and enough seconds to include the final exit and return")
    import fcntl
    lock = Path("/tmp/validation.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    raise SystemExit(0 if main(args.mode, args.seconds, args.rate, args.signal_restart) else 1)
