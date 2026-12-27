"""Durable outbox for the manual MQTT command CLI."""

import json
import sqlite3

from fleetsentinel_ingest.mqtt_contract import canonical, identity
from fleetsentinel_ingest.collection_policy import Policy
from fleetsentinel_ingest.control.vehicle import validate_clip_command


CLI_COMMANDS = ("collection_policy", "history_request", "diagnostic", "clip_request", "clip_status")


class CommandStore:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS commands (id TEXT PRIMARY KEY, vehicle TEXT, expires INTEGER, desired BLOB, reported BLOB)"
        )

    def submit(self, command, now_ms):
        identity(command["command_id"])
        identity(command["vehicle_id"])
        if command["type"] not in CLI_COMMANDS:
            raise ValueError("unsupported operator command. Use the Spring API for live sessions and exports")
        if (
            type(command["expires_at_ms"]) is not int
            or not now_ms < command["expires_at_ms"] <= now_ms + 300000
        ):
            raise ValueError("command must expire within five minutes")
        if command["type"] == "collection_policy":
            Policy.from_command(command)
        elif command["type"] in ("clip_request", "clip_status"):
            validate_clip_command(command)
        wire = canonical(command)
        if len(wire) > 8192:
            raise ValueError("command too large")
        with self.db:
            row = self.db.execute(
                "SELECT desired FROM commands WHERE id=?", (command["command_id"],)
            ).fetchone()
            if row and row[0] != wire:
                raise ValueError("command id already used")
            self.db.execute(
                "INSERT OR IGNORE INTO commands VALUES (?,?,?,?,NULL)",
                (command["command_id"], command["vehicle_id"], command["expires_at_ms"], wire),
            )

    def pending(self, now_ms):
        rows = self.db.execute(
            "SELECT desired FROM commands WHERE reported IS NULL AND expires>? ORDER BY id", (now_ms,)
        )
        # Older databases can contain pending commands now owned by the Spring API.
        commands = (json.loads(wire) for (wire,) in rows)
        return [command for command in commands if command["type"] in CLI_COMMANDS]

    def report(self, topic, result):
        if not isinstance(result, dict) or result.get("status") not in ("applied", "rejected", "expired"):
            return False
        if topic != f"fleet/v1/{result.get('vehicle_id')}/reported":
            return False
        with self.db:
            cursor = self.db.execute(
                "UPDATE commands SET reported=? WHERE id=? AND vehicle=? AND reported IS NULL",
                (canonical(result), result.get("command_id"), result.get("vehicle_id")),
            )
            return cursor.rowcount == 1

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
