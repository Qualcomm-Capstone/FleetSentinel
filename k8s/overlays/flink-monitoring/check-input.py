"""Run inside the validation Pod with RUN START_EPOCH END_EPOCH arguments."""

import sys
import uuid

from confluent_kafka import Consumer, TopicPartition

run, start, end = sys.argv[1:]
topic = "telemetry.records"
client = Consumer(
    {
        "bootstrap.servers": "kafka-0.kafka:9092",
        "group.id": uuid.uuid4().hex,
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    }
)
try:
    partitions = client.list_topics(topic, timeout=10).topics[topic].partitions

    def offsets(t):
        stamps = [TopicPartition(topic, p, int(t * 1000)) for p in partitions]
        return {
            i.partition: i.offset if i.offset >= 0 else client.get_watermark_offsets(i)[1]
            for i in client.offsets_for_times(stamps, timeout=10)
        }

    low, high = offsets(float(start) - 2), offsets(float(end) + 2)
    count = 0
    keys = set()
    for p in partitions:
        if low[p] >= high[p]:
            continue
        client.assign([TopicPartition(topic, p, low[p])])
        while True:
            msg = client.poll(10)
            if msg is None or msg.error():
                raise RuntimeError(f"partition {p} did not reach its expected end")
            hdr = dict(msg.headers() or [])
            if hdr.get("boot_id") == run.encode():
                count += 1
                keys.add((hdr["vehicle_id"], hdr["seq"]))
            if msg.offset() + 1 >= high[p]:
                break
    print(f"{run}\t{count}\t{len(keys)}")
finally:
    client.close()
