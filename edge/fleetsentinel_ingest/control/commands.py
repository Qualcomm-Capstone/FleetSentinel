"""Single-owner durable operator dispatcher; mTLS service identity authorizes commands.

This local control-plane implementation is not a multi-replica database. A production
API must add per-operator authorization/audit and a shared transactional database.
"""
import json
import sqlite3

from fleetsentinel_ingest.mqtt_contract import canonical, identity
from fleetsentinel_ingest.collection_policy import Policy
from .vehicle import validate_clip_command


class CommandStore:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS commands (id TEXT PRIMARY KEY, vehicle TEXT, expires INTEGER, desired BLOB, reported BLOB)")
        self.db.execute("CREATE TABLE IF NOT EXISTS command_owners (command_id TEXT PRIMARY KEY, owner TEXT NOT NULL)")

    def submit(self, command, now_ms, *, owner=None):
        identity(command["command_id"])
        identity(command["vehicle_id"])
        if command["type"] not in ("collection_policy", "history_request", "diagnostic", "clip_request", "clip_status", "live_sync", "raw_export_request", "raw_export_status", "raw_export_retry"):
            raise ValueError("unsupported operator command")
        if type(command["expires_at_ms"]) is not int or not now_ms < command["expires_at_ms"] <= now_ms + 300000:
            raise ValueError("command must expire within five minutes")
        if command["type"] == "collection_policy":
            Policy.from_command(command)
        elif command["type"] == "live_sync":
            from fleetsentinel_ingest.live.sessions import validate_live_command
            validate_live_command(command)
        elif command["type"] == "raw_export_request":
            from fleetsentinel_ingest.clips.exports import validate_export
            validate_export(command)
        elif command["type"] in ("raw_export_status", "raw_export_retry"):
            identity(command["request_id"])
        elif command["type"] in ("clip_request", "clip_status"):
            validate_clip_command(command)
        wire = canonical(command)
        if len(wire) > 8192:
            raise ValueError("command too large")
        with self.db:
            row = self.db.execute("SELECT desired FROM commands WHERE id=?", (command["command_id"],)).fetchone()
            if row and row[0] != wire:
                raise ValueError("command id already used")
            if owner is not None:
                existing = self.db.execute("SELECT owner FROM command_owners WHERE command_id=?", (command["command_id"],)).fetchone()
                if row and (not existing or existing[0] != owner):
                    raise ValueError("command owner differs")
                self.db.execute("INSERT OR IGNORE INTO command_owners VALUES (?,?)", (command["command_id"], owner))
            self.db.execute("INSERT OR IGNORE INTO commands VALUES (?,?,?,?,NULL)",
                            (command["command_id"], command["vehicle_id"], command["expires_at_ms"], wire))

    def pending(self, now_ms):
        return [json.loads(row[0]) for row in self.db.execute(
            "SELECT desired FROM commands WHERE reported IS NULL AND expires>? ORDER BY id", (now_ms,))]

    def report(self, topic, result):
        if not isinstance(result, dict) or result.get("status") not in ("applied", "rejected", "expired"):
            return False
        if topic != f"fleet/v1/{result.get('vehicle_id')}/reported":
            return False
        with self.db:
            cursor = self.db.execute("UPDATE commands SET reported=? WHERE id=? AND vehicle=? AND reported IS NULL",
                                     (canonical(result), result.get("command_id"), result.get("vehicle_id")))
            return cursor.rowcount == 1

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
