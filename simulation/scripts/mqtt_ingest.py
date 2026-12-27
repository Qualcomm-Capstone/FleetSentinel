#!/usr/bin/env python3
"""MQTT adapter for edge JSONL signals and manual operator commands.

Run from simulation with .venv/bin/python scripts/mqtt_ingest.py --help.
Input is vehicle-signal JSON (timestamps in microseconds), optionally wrapped as
{"signal": <row>, "anomaly": true}. No raw image or lidar payload belongs here.
Run the operator on an isolated broker. The command-service certificate must
have a single active connection, so stop Spring live control on that broker first.
"""
import argparse
import json
import logging
import os
import random
from pathlib import Path
import sys
import time

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "edge")]

from fleetsentinel_ingest.agent.config import AgentConfig, MqttSettings, RawSettings
from fleetsentinel_ingest.agent.service import serve
from fleetsentinel_ingest.agent.settings import Settings
from fleetsentinel_ingest.collection_policy import Policy
from simulation.control.commands import CLI_COMMANDS, CommandStore
from fleetsentinel_ingest.mqtt_contract import canonical, identity
from fleetsentinel_ingest.mqtt_runtime import Connection


def run_edge(args):
    policy = Policy(**json.loads(args.policy.read_text())) if args.policy else Policy()
    raw = None
    if args.raw_spool:
        raw = RawSettings(
            args.raw_spool,
            max_bytes=args.raw_max_bytes,
            incident_max_bytes=args.raw_incident_max_bytes,
            object_ca=args.object_ca,
            legacy_wal=args.legacy_wal,
            retry_failed=args.retry_failed_clips,
            sources=tuple(args.raw_mcap),
        )
    mqtt = MqttSettings(args.host, args.port, args.ca, args.cert, args.key, args.client_id)
    config = AgentConfig(
        args.vehicle,
        args.db,
        policy,
        mqtt,
        raw=raw,
        retention_ms=args.retention_ms,
        max_pending_bytes=args.max_pending_bytes,
        max_db_bytes=args.max_db_bytes,
    )
    return serve(Settings(config), exit_on_eof=False)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=["edge", "operator"])
    parser.add_argument("--host", default=os.getenv("MQTT_HOST") or "localhost")
    parser.add_argument("--port", type=int, default=os.getenv("MQTT_PORT") or 8883)
    for flag in ("ca", "cert", "key"):
        parser.add_argument(f"--{flag}", type=Path, required=True)
    parser.add_argument("--client-id", required=True, help="unique stable MQTT session id")
    parser.add_argument("--vehicle")
    parser.add_argument("--db", type=Path, help="required for edge/operator; never automatically cleared")
    parser.add_argument(
        "--policy", type=Path, help="initial edge policy JSON; persisted commands take precedence"
    )
    parser.add_argument("--command", type=Path,
                        help=f"JSON for {', '.join(CLI_COMMANDS)}. Omit to resume pending commands")
    parser.add_argument("--retention-ms", type=int, default=3600000)
    parser.add_argument("--max-pending-bytes", type=int, default=256 * 1024 * 1024)
    parser.add_argument(
        "--max-db-bytes",
        type=int,
        default=2 * 1024**3,
        help="edge SQLite main-file limit including metadata; reserve extra disk for WAL/raw files",
    )
    parser.add_argument("--raw-spool", type=Path, help="managed raw directory, separate from source datasets")
    parser.add_argument(
        "--raw-mcap",
        type=Path,
        action="append",
        default=[],
        help="read-only source MCAP to replay at wall-clock speed; repeat for multiple files",
    )
    parser.add_argument(
        "--object-ca", type=Path, help="additional object-storage CA; system roots trusted by default"
    )
    parser.add_argument("--raw-max-bytes", type=int, default=128 * 1024**3)
    parser.add_argument(
        "--raw-incident-max-bytes",
        type=int,
        help="incident budget; defaults to half the raw budget on first startup",
    )
    parser.add_argument(
        "--legacy-wal",
        type=Path,
        default=Path("./wal-segments"),
        help="legacy upload state must be drained before MQTT raw collection starts",
    )
    parser.add_argument(
        "--retry-failed-clips",
        action="store_true",
        help="explicitly retry local failed uploads after an operator fix; keep job IDs and parts",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    identity(args.client_id)
    if args.db is None:
        parser.error("--db is required")
    if args.raw_spool or args.raw_mcap or args.retry_failed_clips:
        if args.role != "edge" or not args.raw_spool:
            parser.error("raw clips require edge --raw-spool")
        if any(path.suffix.lower() != ".mcap" for path in args.raw_mcap):
            parser.error("--raw-mcap accepts only .mcap source files")
    if args.role == "edge":
        if not args.vehicle:
            parser.error("edge requires --vehicle")
    return args


def main():
    args = parse_args()
    try:
        return run_edge(args) if args.role == "edge" else run_operator(args)
    except KeyboardInterrupt:
        return 0


def run_operator(args):
    connection = Connection(
        args.client_id, args.host, args.port, args.ca, args.cert, args.key, ["fleet/v1/+/reported"]
    )
    resource = CommandStore(args.db)
    try:
        if args.command:
            resource.submit(json.loads(args.command.read_text()), int(time.time() * 1000))

        def receive(topic, payload):
            result = json.loads(payload)
            if resource.report(topic, result):
                print(json.dumps(result, sort_keys=True), flush=True)

        connection.start()
        next_command = 0
        time.sleep(random.uniform(0, 1))
        while True:
            now = int(time.time() * 1000)
            try:
                connection.drain(receive)
                if now >= next_command:
                    for command in resource.pending(now):
                        connection.publish(f"fleet/v1/{command['vehicle_id']}/command", canonical(command))
                    next_command = now + 2000
            except ConnectionError:
                pass
            time.sleep(0.1)
    finally:
        connection.close()
        resource.close()


if __name__ == "__main__":
    raise SystemExit(main())
