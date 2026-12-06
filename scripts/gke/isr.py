"""Require exactly the configured partitions and full ISR for each topic."""
import json
import re
import sys


def expected(config):
    topics = {config["KAFKA_TOPIC_" + key]: int(config[partitions + "_PARTITIONS"])
              for key, partitions in (("RECORDS", "RECORD"), ("DLQ", "RECORD"), ("ALERTS", "ALERT"))}
    return {(name, p) for name, count in topics.items() for p in range(count)}


def healthy(config, output):
    full = set()
    for row in output.splitlines():
        fields = dict(re.findall(r"(\w+):\s*([^\s]+)", row))
        if "Partition" not in fields:
            continue
        replicas = set(fields.get("Replicas", "").split(","))
        if (fields.get("Leader", "-1") != "-1" and len(replicas) == int(config["REPLICATION_FACTOR"])
                and set(fields.get("Isr", "").split(",")) == replicas):
            full.add((fields["Topic"], int(fields["Partition"])))
    return expected(config) <= full


if __name__ == "__main__":
    config = json.load(sys.stdin)["data"]
    if len(sys.argv) == 1:
        print(config["KAFKA_BOOTSTRAP"])
        print("|".join(re.escape(topic) for topic in sorted({x[0] for x in expected(config)})))
    else:
        with open(sys.argv[1]) as stream:
            sys.exit(0 if healthy(config, stream.read()) else 1)
