"""Parse the standalone host's TOML without starting workers or opening state."""

from dataclasses import dataclass, fields
from pathlib import Path
import ssl
import tomllib

from ..collection_policy import Policy
from .config import AgentConfig, LiveSettings, MqttSettings, RawSettings


@dataclass(frozen=True)
class Settings:
    config: AgentConfig
    fifo: Path | None = None

    @property
    def status_path(self):
        db = self.config.database
        return db.with_name(db.name + ".status.json")


def check_keys(table, allowed):
    if not isinstance(table, dict):
        raise ValueError("expected a TOML table")
    unknown = table.keys() - set(allowed)
    if unknown:
        raise ValueError(f"unknown settings: {', '.join(sorted(unknown))}")


def load_settings(path: Path, *, validate_files=True, service=False):
    def resolve(value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("expected a nonempty path")
        return path.parent.absolute() / value

    with path.open("rb") as stream:
        doc = tomllib.load(stream)
    check_keys(doc, {"agent", "policy", "mqtt", "raw", "live"})
    agent = doc.get("agent", {})
    check_keys(
        agent, {"vehicle", "database", "offline", "fifo", "retention_ms", "max_pending_bytes", "max_db_bytes"}
    )
    if "vehicle" not in agent:
        raise ValueError("agent.vehicle is required")
    offline = agent.pop("offline", False)
    if type(offline) is not bool or ("mqtt" in doc) == offline:
        raise ValueError("configure [mqtt] or set agent.offline = true")
    database = resolve(agent.pop("database", None)).resolve()
    fifo = resolve(agent.pop("fifo")) if "fifo" in agent else None
    if service and not fifo:
        raise ValueError("service mode requires agent.fifo")
    reserved = {
        database.with_name(database.name + suffix)
        for suffix in ("", ".lock", ".status.json", "-wal", "-shm", "-journal")
    }
    if fifo and fifo.resolve() in reserved:
        raise ValueError("input FIFO conflicts with agent state")
    if validate_files and database.exists() and not database.is_file():
        raise ValueError("agent.database must be a file")
    if validate_files and fifo and (fifo.is_symlink() or (fifo.exists() and not fifo.is_fifo())):
        raise ValueError("agent.fifo must be a named pipe")
    policy = doc.get("policy", {})
    check_keys(policy, {field.name for field in fields(Policy)})
    mqtt = None if offline else _mqtt(doc["mqtt"], resolve, validate_files)
    raw = _raw(doc["raw"], resolve, offline, validate_files) if "raw" in doc else None
    live = _live(doc["live"], mqtt, raw, validate_files) if "live" in doc else None
    return Settings(
        AgentConfig(database=database, policy=Policy(**policy), mqtt=mqtt, raw=raw, live=live, **agent), fifo
    )


def _mqtt(opts, resolve, validate_files):
    check_keys(opts, {"host", "port", "ca", "cert", "key", "client_id"})
    if "host" not in opts:
        raise ValueError("mqtt.host is required")
    for key in ("ca", "cert", "key"):
        opts[key] = resolve(opts.get(key))
    opts.setdefault("port", 8883)
    mqtt = MqttSettings(**opts)
    if validate_files:
        context = ssl.create_default_context(cafile=mqtt.ca)
        context.load_cert_chain(mqtt.cert, mqtt.key, password=lambda: b"")
    return mqtt


def _raw(opts, resolve, offline, validate_files):
    check_keys(
        opts,
        {
            "root",
            "sources",
            "max_bytes",
            "incident_max_bytes",
            "retention_us",
            "object_ca",
            "legacy_wal",
            "rate_bytes",
        },
    )
    if "root" not in opts:
        raise ValueError("raw.root is required")
    for key in ("root", "object_ca", "legacy_wal"):
        if key in opts:
            opts[key] = resolve(opts[key])
    sources = opts.pop("sources", [])
    if not isinstance(sources, list):
        raise ValueError("raw.sources must be an array")
    raw = RawSettings(**opts, sources=tuple(map(resolve, sources)), upload=not offline)
    for value in (raw.max_bytes, raw.retention_us, raw.rate_bytes, raw.incident_max_bytes):
        if value is not None and (type(value) is not int or value <= 0):
            raise ValueError("invalid raw storage or rate limit")
    if raw.max_bytes < 2 or (raw.incident_max_bytes or 0) >= raw.max_bytes:
        raise ValueError("invalid incident budget")
    if validate_files:
        _validate_raw_paths(raw)
    return raw


def _validate_raw_paths(raw):
    if raw.root.is_symlink() or (raw.root.exists() and not raw.root.is_dir()):
        raise ValueError("invalid raw storage directory")
    for source in raw.sources:
        if (
            source.suffix.lower() != ".mcap"
            or not source.is_file()
            or source.resolve().is_relative_to(raw.root.resolve())
        ):
            raise ValueError("raw.sources must be MCAP files outside the managed spool")
    if raw.object_ca:
        ssl.create_default_context(cafile=raw.object_ca)


def _live(opts, mqtt, raw, validate_files):
    check_keys(opts, {"media_url", "signaling_url"})
    if not mqtt or not raw or not raw.sources:
        raise ValueError("live requires MQTT and an MCAP camera source")
    if "media_url" not in opts:
        raise ValueError("live.media_url is required")
    live = LiveSettings(**opts)
    if validate_files:
        from ..live.media import validate_endpoints

        validate_endpoints(live.media_url, live.signaling_url)
        from ..live.codec import PreviewLayer  # noqa: F401 - check optional live dependencies
    return live
