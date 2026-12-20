"""Typed per-vehicle component settings shared by the service and embedded hosts."""

from dataclasses import dataclass, field
from pathlib import Path

from ..collection_policy import Policy
from ..mqtt_contract import identity


@dataclass(frozen=True)
class MqttSettings:
    host: str
    port: int
    ca: Path
    cert: Path
    key: Path
    client_id: str | None = None

    def __post_init__(self):
        if not isinstance(self.host, str) or not self.host.strip():
            raise ValueError("mqtt.host is required")
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ValueError("invalid mqtt.port")
        if self.client_id is not None:
            identity(self.client_id)

    @classmethod
    def for_vehicle(cls, host, port, pki, vehicle):
        identity(vehicle)
        return cls(host, port, pki / "ca.crt", pki / f"{vehicle}.crt", pki / f"{vehicle}.key")


@dataclass(frozen=True)
class RawSettings:
    root: Path
    max_bytes: int = 128 * 1024**3
    incident_max_bytes: int | None = None
    retention_us: int = 3_600_000_000
    upload: bool = True
    object_ca: Path | None = None
    rate_bytes: int | None = None
    legacy_wal: Path | None = None
    retry_failed: bool = False
    # None means the host owns capture. An empty tuple enables retention only.
    sources: tuple[Path, ...] | None = None


@dataclass(frozen=True)
class LiveSettings:
    media_url: str
    signaling_url: str | None = None
    source_clock: str = "wall"
    encoder_backend: str = "software"
    exports: bool = True


@dataclass(frozen=True)
class AgentConfig:
    vehicle: str
    database: Path
    policy: Policy = field(default_factory=Policy)
    mqtt: MqttSettings | None = None
    raw: RawSettings | None = None
    live: LiveSettings | None = None
    retention_ms: int = 3_600_000
    max_pending_bytes: int = 256 * 1024**2
    max_db_bytes: int = 2 * 1024**3

    def __post_init__(self):
        identity(self.vehicle)
        if any(
            type(n) is not int or n <= 0
            for n in (self.retention_ms, self.max_pending_bytes, self.max_db_bytes)
        ):
            raise ValueError("invalid storage bounds")
        if self.max_db_bytes < 256 * 1024:
            raise ValueError("SQLite database limit must be at least 256 KiB")
        if self.live and self.live.exports and not self.raw:
            raise ValueError("live exports require raw storage")
