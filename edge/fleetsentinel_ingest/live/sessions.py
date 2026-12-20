"""Durable viewer leases and shared camera demand, independent of media bytes.

The HTTP owner calls this from one event loop. An unguessable viewer ID is a
capability, not a vehicle identity. Production routing must authenticate operators
before minting capabilities; the development server is loopback-only.
"""
from __future__ import annotations

import hashlib
import hmac
import secrets
import sqlite3
import time

from fleetsentinel_ingest.mqtt_contract import identity

CAMERAS = tuple("CAM_" + name for name in (
    "FRONT", "FRONT_LEFT", "FRONT_RIGHT", "BACK", "BACK_LEFT", "BACK_RIGHT"))
VIEW_MS = 600_000
PRESENCE_MS = 20_000
EDGE_LEASE_MS = 30_000
CONNECT_MS = 30_000


class SessionError(ValueError):
    pass


def peer_tag(peer):
    # Never expose the signaling exchange capability in a health report.
    return hashlib.sha256(peer.encode()).hexdigest()[:24]


class LiveSessions:
    def __init__(self, path, *, clock_ms=None, cameras=CAMERAS, direct=False,
                 uplink_bps=6_000_000, stream_bps=2_000_000):
        if not 100_000 <= stream_bps <= 2_000_000 or not 100_000 <= uplink_bps <= 6_000_000:
            raise ValueError("unsupported live bitrate budget")
        self.direct, self.uplink_bps, self.stream_bps = direct, uplink_bps, stream_bps
        self.clock = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.cameras = tuple(cameras)
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS live_viewers (
              id TEXT PRIMARY KEY, vehicle TEXT NOT NULL, camera TEXT NOT NULL,
              started_ms INTEGER NOT NULL, expires_ms INTEGER NOT NULL,
              present_until_ms INTEGER NOT NULL, ended TEXT);
            CREATE TABLE IF NOT EXISTS live_channels (
              vehicle TEXT NOT NULL, camera TEXT NOT NULL, generation TEXT NOT NULL,
              PRIMARY KEY(vehicle,camera));
            CREATE TABLE IF NOT EXISTS live_versions (
              vehicle TEXT PRIMARY KEY, version INTEGER NOT NULL);
        """)
        if "publish_token" not in {r[1] for r in self.db.execute("PRAGMA table_info(live_channels)")}:
            with self.db:
                self.db.execute("ALTER TABLE live_channels ADD COLUMN publish_token TEXT NOT NULL DEFAULT ''")
        columns = {r[1] for r in self.db.execute("PRAGMA table_info(live_viewers)")}
        with self.db:
            if "relay" not in {r[1] for r in self.db.execute("PRAGMA table_info(live_channels)")}:
                self.db.execute("ALTER TABLE live_channels ADD COLUMN relay INTEGER NOT NULL DEFAULT 1")
            if "peer" not in columns:
                self.db.execute("ALTER TABLE live_viewers ADD COLUMN peer TEXT")
            if "mutation_version" not in columns:
                self.db.execute("ALTER TABLE live_viewers ADD COLUMN mutation_version INTEGER NOT NULL DEFAULT 0")
            if "first_frame_ms" not in columns:
                self.db.execute("ALTER TABLE live_viewers ADD COLUMN first_frame_ms INTEGER")
            if "connect_until_ms" not in columns:
                self.db.execute("ALTER TABLE live_viewers ADD COLUMN connect_until_ms INTEGER NOT NULL DEFAULT 0")
                self.db.execute("UPDATE live_viewers SET connect_until_ms=started_ms+?", (CONNECT_MS,))

    def _camera(self, camera):
        if camera not in self.cameras:
            raise SessionError("unknown camera")

    def expire(self):
        now = self.clock()
        with self.db:
            self.db.execute("""UPDATE live_viewers SET ended=CASE
                WHEN expires_ms<=? THEN 'EXPIRED'
                WHEN first_frame_ms IS NULL AND connect_until_ms<=? AND connect_until_ms<=present_until_ms THEN 'START_TIMEOUT'
                ELSE 'DISCONNECTED' END
                WHERE ended IS NULL AND (expires_ms<=? OR present_until_ms<=?
                    OR (first_frame_ms IS NULL AND connect_until_ms<=?))""", (now, now, now, now, now))
            self.db.execute("""DELETE FROM live_channels WHERE NOT EXISTS (
                SELECT 1 FROM live_viewers v WHERE v.vehicle=live_channels.vehicle
                AND v.camera=live_channels.camera AND v.ended IS NULL)""")

    def _ensure_channel(self, vehicle, camera):
        self.db.execute("INSERT OR IGNORE INTO live_channels (vehicle,camera,generation,publish_token,relay) VALUES (?,?,?,?,?)",
                        (vehicle, camera, secrets.token_hex(16), secrets.token_hex(24), int(not self.direct)))

    def _admit(self, vehicle, camera):
        self._ensure_channel(vehicle, camera)
        if not self.direct:
            return
        # Reserve the target rate for each pending viewer too. Count existing
        # direct peers during handover until their own WHEP frame arrives.
        groups, outputs = self._load(vehicle)
        target = next(g for g in groups if g["camera"] == camera)
        if not target["relay"] and target["viewers"] > 1 and outputs * self.stream_bps > self.uplink_bps:
            self.db.execute("UPDATE live_channels SET relay=1 WHERE vehicle=? AND camera=?", (vehicle, camera))
        # One encoder for the new relay replaces the would-be new peer. Reduce
        # rates during overlap. Reject atomically if even minimum rates do not fit.
        if outputs * 100_000 > self.uplink_bps:
            raise SessionError("insufficient uplink for a new stream")

    def _load(self, vehicle):
        groups = self.db.execute("""SELECT c.camera,c.relay,c.generation,COUNT(*) AS viewers,COUNT(v.peer) AS peers
            FROM live_channels c JOIN live_viewers v USING(vehicle,camera)
            WHERE c.vehicle=? AND v.ended IS NULL GROUP BY c.camera""", (vehicle,)).fetchall()
        outputs = sum(1 + g["peers"] if g["relay"] else g["viewers"] for g in groups)
        return groups, outputs

    def relieve_congestion(self, vehicle, tags, *, stream=None):
        if not self.direct or not isinstance(tags, list):
            return False
        affected = {tag for tag in tags if isinstance(tag, str)}
        if len(affected) < 2:
            return False
        self.expire()
        groups, outputs = self._load(vehicle)
        # Unlike admission, every existing peer stays up alongside the new WHIP sender.
        if (outputs + 1) * 100_000 > self.uplink_bps:
            return False
        for group in sorted(groups, key=lambda g: -g["peers"]):
            if stream is not None and stream != f"live/{vehicle}/{group['camera']}/{group['generation']}":
                continue
            if group["relay"] or group["peers"] < 2:
                continue
            peers = self.db.execute("""SELECT peer FROM live_viewers WHERE vehicle=? AND camera=?
                AND ended IS NULL AND peer IS NOT NULL""", (vehicle, group["camera"]))
            if sum(peer_tag(row[0]) in affected for row in peers) >= 2:
                with self.db:
                    self.db.execute("UPDATE live_channels SET relay=1 WHERE vehicle=? AND camera=?",
                                    (vehicle, group["camera"]))
                return True
        return False

    def negotiate(self, sid, stream):
        view = self.get(sid)
        if view.get("stream") != stream or view.get("route") != "peer":
            raise SessionError("stale peer negotiation")
        peer = secrets.token_hex(24)
        with self.db:
            self.db.execute("UPDATE live_viewers SET peer=? WHERE id=?", (peer, sid))
        return peer

    def owns_exchange(self, sid, peer):
        self.expire()
        return self.db.execute("SELECT 1 FROM live_viewers WHERE id=? AND peer=? AND ended IS NULL",
                               (sid, peer)).fetchone() is not None

    def switched_to_relay(self, sid, stream):
        view = self.get(sid)
        if view.get("stream") != stream or view.get("route") != "mediamtx":
            return False
        with self.db:
            return bool(self.db.execute("UPDATE live_viewers SET peer=NULL WHERE id=? AND peer IS NOT NULL",
                                        (sid,)).rowcount)

    def start(self, vehicle, camera="CAM_FRONT"):
        identity(vehicle)
        self._camera(camera)
        self.expire()
        now, sid = self.clock(), secrets.token_hex(24)
        with self.db:
            self.db.execute("""INSERT INTO live_viewers
                (id,vehicle,camera,started_ms,expires_ms,present_until_ms,ended,first_frame_ms,connect_until_ms)
                VALUES (?,?,?,?,?,?,NULL,NULL,?)""",
                            (sid, vehicle, camera, now, now + VIEW_MS, now + PRESENCE_MS, now + CONNECT_MS))
            self._admit(vehicle, camera)
        return self.get(sid)

    def get(self, sid):
        self.expire()
        row = self.db.execute("SELECT * FROM live_viewers WHERE id=?", (sid,)).fetchone()
        if row is None:
            raise SessionError("unknown viewer session")
        result = dict(row)
        result.pop("peer")
        result["server_ms"] = self.clock()
        if row["ended"] is None:
            generation, relay = self.db.execute("SELECT generation,relay FROM live_channels WHERE vehicle=? AND camera=?",
                                                (row["vehicle"], row["camera"])).fetchone()
            result["route"] = "mediamtx" if relay or not self.direct else "peer"
            result["stream"] = f"live/{row['vehicle']}/{row['camera']}/{generation}"
        return result

    def change(self, sid, *, camera=None, renew=False, frame_received=False, mutation_version=None):
        current = self.get(sid)
        if current["ended"]:
            raise SessionError("viewer session has ended")
        if mutation_version is not None:
            if type(mutation_version) is not int or not 0 < mutation_version <= 9007199254740991:
                raise SessionError("invalid viewer mutation version")
            if mutation_version <= current["mutation_version"]:
                return current  # Delayed/duplicate intent cannot undo a newer choice.
        camera = current["camera"] if camera is None else camera
        self._camera(camera)
        now = self.clock()
        switched = camera != current["camera"]
        first = None if switched else (current["first_frame_ms"] if current["first_frame_ms"] is not None else (now if frame_received else None))
        with self.db:
            if mutation_version is not None:
                self.db.execute("UPDATE live_viewers SET mutation_version=? WHERE id=?", (mutation_version, sid))
            self.db.execute("UPDATE live_viewers SET camera=?,present_until_ms=?,expires_ms=?,first_frame_ms=?,connect_until_ms=? WHERE id=?",
                            (camera, now + PRESENCE_MS, now + VIEW_MS if renew else current["expires_ms"], first,
                             now + CONNECT_MS if switched else current["connect_until_ms"], sid))
            if switched:
                self.db.execute("UPDATE live_viewers SET peer=NULL WHERE id=?", (sid,))
                self._admit(current["vehicle"], camera)
        return self.get(sid)

    def stop(self, sid):
        self.get(sid)
        with self.db:
            self.db.execute("UPDATE live_viewers SET ended=COALESCE(ended,'STOPPED') WHERE id=?", (sid,))
        return self.get(sid)

    def vehicles(self):
        return [row[0] for row in self.db.execute("SELECT DISTINCT vehicle FROM live_viewers")]

    def desired(self, vehicle):
        """Group demand by camera while preserving independent viewer leases."""
        self.expire()
        return [dict(camera=r["camera"], stream=f"live/{vehicle}/{r['camera']}/{r['generation']}",
                     viewers=r["viewers"])
                for r in self.db.execute("""SELECT c.camera,c.generation,COUNT(*) AS viewers
                    FROM live_channels c JOIN live_viewers v USING(vehicle,camera)
                    WHERE c.vehicle=? AND v.ended IS NULL GROUP BY c.camera,c.generation ORDER BY c.camera""",
                                        (vehicle,))]

    def command(self, vehicle):
        """A complete desired-state snapshot with a monotonic persisted version.

        Old MQTT deliveries cannot revive a stopped channel. The edge deadline
        bounds orphan publishing if the coordinator or connection disappears.
        """
        channels = self.desired(vehicle)
        for channel in channels:
            key = (vehicle, channel["camera"])
            token, relay = self.db.execute(
                "SELECT publish_token,relay FROM live_channels WHERE vehicle=? AND camera=?", key).fetchone()
            channel["publish_token"] = token
            if self.direct:
                channel["media"] = bool(relay)
                channel["peers"] = [row[0] for row in self.db.execute(
                    "SELECT peer FROM live_viewers WHERE vehicle=? AND camera=? AND ended IS NULL AND peer IS NOT NULL", key)]
        now = self.clock()
        with self.db:
            self.db.execute("INSERT INTO live_versions VALUES (?,1) ON CONFLICT(vehicle) "
                            "DO UPDATE SET version=version+1", (vehicle,))
            version = self.db.execute("SELECT version FROM live_versions WHERE vehicle=?", (vehicle,)).fetchone()[0]
        return dict(type="live_sync", command_id=secrets.token_hex(16), vehicle_id=vehicle,
                    version=version, expires_at_ms=now + EDGE_LEASE_MS, channels=channels,
                    uplink_bps=self.uplink_bps, stream_bps=self.stream_bps)

    def authorize_media(self, action, stream, token):
        self.expire()
        if not isinstance(token, str) or not token:
            return False
        if action == "read":
            try:
                viewer = self.get(token)
                return viewer.get("stream") == stream and viewer.get("route") == "mediamtx"
            except SessionError:
                return False
        if action == "publish":
            for row in self.db.execute("SELECT * FROM live_channels"):
                expected = f"live/{row['vehicle']}/{row['camera']}/{row['generation']}"
                if (row["relay"] or not self.direct) and expected == stream and hmac.compare_digest(row["publish_token"], token):
                    return True
        return False

    def close(self):
        self.db.close()


def validate_live_command(command, cameras=CAMERAS):
    if type(command.get("version")) is not int or command["version"] <= 0:
        raise ValueError("invalid live version")
    channels = command.get("channels")
    if not isinstance(channels, list) or len(channels) > len(cameras):
        raise ValueError("invalid live channels")
    seen, peer_ids = set(), set()
    for name, limit in (("uplink_bps", 6_000_000), ("stream_bps", 2_000_000)):
        value = command.get(name, limit)
        if type(value) is not int or not 100_000 <= value <= limit:
            raise ValueError("invalid bitrate budget")
    for channel in channels:
        if not isinstance(channel, dict) or channel.get("camera") not in cameras:
            raise ValueError("unknown live camera")
        peers = channel.get("peers", [])
        if not isinstance(peers, list) or type(channel.get("media", True)) is not bool:
            raise ValueError("invalid publisher targets")
        for peer in peers:
            if (not isinstance(peer, str) or len(peer) != 48 or peer in peer_ids
                    or any(c not in "0123456789abcdef" for c in peer)):
                raise ValueError("invalid negotiation capability")
            peer_ids.add(peer)
        camera = channel["camera"]
        token = channel.get("publish_token", "")
        if not isinstance(token, str) or len(token) != 48 or any(c not in "0123456789abcdef" for c in token):
            raise ValueError("invalid publish capability")
        if camera in seen:
            raise ValueError("duplicate live camera")
        seen.add(camera)
        stream = channel.get("stream", "")
        prefix = f"live/{command['vehicle_id']}/{camera}/"
        if not isinstance(stream, str):
            raise ValueError("invalid live stream identity")
        suffix = stream.removeprefix(prefix)
        if (not stream.startswith(prefix) or len(suffix) != 32
                or any(c not in "0123456789abcdef" for c in suffix)):
            raise ValueError("invalid live stream identity")
    return channels
