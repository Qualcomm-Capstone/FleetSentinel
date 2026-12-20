#!/usr/bin/env python3
"""Replay individual nuScenes sensor events into durable edge storage at 1x speed.

Signal/perception records follow the collection policy. Raw frames are fsynced individually
and retained locally; only anomaly or explicit clip requests select raw uploads.
The default windows are 500 ms normally and 100 ms during focus.
--offline records locally; rerun the same state directory to resume.
"""
import argparse
from contextlib import ExitStack
from dataclasses import asdict
import fcntl
import json
import logging
import math
import os
from pathlib import Path
import queue
import sys
import time

if __name__ == "__main__":
    # Set this before nuScenes or a transitive import initializes NumPy.
    os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "edge")]

from fleetsentinel_ingest.collection_policy import Collector, Policy
from simulation.fleet_replay import drained
from fleetsentinel_ingest.mqtt_runtime import Connection, EdgeRuntime
from simulation.nuscenes.nuscenes_player import iter_scene_events, open_sensor_files, scene_calibration
from simulation.nuscenes.nuscenes_runtime import SceneReplay
from fleetsentinel_ingest.raw_recorder import RawRecorder
from fleetsentinel_ingest.raw_store import RawStore
from fleetsentinel_ingest.telemetry_store import TelemetryStore
from fleetsentinel_ingest.transmission import RawTransmissionScheduler


POLL_US = 5_000


class OfflineConnection:
    online = False

    def drain(self, callback):
        pass

    def publish(self, topic, payload):
        raise ConnectionError("offline recording")


def seconds(value):
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("must be finite and nonnegative")
    return number


def run(args, nusc, scene, can_api=None):
    if not args.offline and not all((args.ca, args.cert, args.key)):
        raise ValueError("online replay requires --ca, --cert and --key")
    if args.state_dir.resolve().is_relative_to(args.dataroot.resolve()):
        raise ValueError("state directory must be outside the read-only source dataset")
    args.state_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        lock = stack.enter_context((args.state_dir / "replay.lock").open("a"))
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        store = stack.enter_context(TelemetryStore(args.state_dir / "edge.sqlite", args.vehicle))
        raw = RawStore(store, args.state_dir / "raw", max_bytes=args.raw_max_bytes,
                       incident_max_bytes=getattr(args, "raw_incident_max_bytes", None) if getattr(args, "raw_incident_max_bytes", None) is not None else "auto",
                       retention_us=int(args.raw_retention_seconds * 1000000))
        # Old continuous-upload experiments must not silently upload their backlog
        # when reopened under the selective business policy.
        if store.db.execute("SELECT 1 FROM raw_selections s WHERE request_id='continuous' AND pinned=1 "
                            "AND NOT EXISTS(SELECT 1 FROM raw_requests r WHERE r.id=s.request_id) LIMIT 1").fetchone():
            raise ValueError("state contains legacy continuous raw uploads; use a new --state-dir")
        initial = Policy(**json.loads(args.policy.read_text())) if args.policy else Policy(channels=("*",), channel_intervals_ms={"raw": 10_000})
        collector = Collector(store, initial, raw_store=raw)
        connection = OfflineConnection()
        uploader = None
        if not args.offline:
            from fleetsentinel_ingest.clip_upload import ClipUploader
            from fleetsentinel_ingest.clip_mqtt import MqttClipTransport
            connection = Connection(args.vehicle, args.host, args.port, args.ca, args.cert, args.key,
                                    [f"fleet/v1/{args.vehicle}/ack/+", f"fleet/v1/{args.vehicle}/command",
                                     f"fleet/v1/{args.vehicle}/clip/response"])
            stack.callback(connection.close)
            uploader = ClipUploader(store, raw, MqttClipTransport(connection, args.vehicle, object_ca=args.object_ca,
                                                                    rate_bytes=args.raw_rate_mib * 1024 ** 2))
            collector.clip_uploader = uploader
            connection.start()
            uploader.start()
            stack.callback(uploader.close)
        runtime = EdgeRuntime(collector, connection, queue.Queue(maxsize=128))
        live = None
        exports = None
        if getattr(args, "live_media_url", None):
            from fleetsentinel_ingest.live_media import LiveEdge
            from fleetsentinel_ingest.raw_exports import RawExports
            live = LiveEdge(store, args.live_media_url, publish=connection.publish,
                            signaling_url=getattr(args, "signaling_url", None),
                            transport=uploader.transport if uploader else None)
            collector.live_edge = live
            live.start()
            stack.callback(live.close)
            exports = RawExports(raw, source_context={"source": "nuscenes_replay", "perception_source": "dataset_annotations"})
            collector.raw_exports = exports
            exports.start()
            stack.callback(exports.close)
        recorder = RawRecorder(raw, scene_id=scene["token"], calibration=scene_calibration(nusc, scene),
                               rotation_us=10_000_000)
        stack.callback(recorder.close)
        raw_sender = RawTransmissionScheduler(collector, recorder, min_segment_ms=args.raw_min_segment_ms)
        player = SceneReplay(iter_scene_events(nusc, scene, args.vehicle, can_api), collector, recorder,
                             source_id=f"{args.version}:{scene['token']}", dataroot=args.dataroot,
                             epoch_us=time.time_ns() // 1000, monotonic_us=time.monotonic_ns() // 1000,
                             live_edge=live, read_raw=stack.enter_context(open_sensor_files(args.dataroot)))
        if live is not None and player.done:
            live.end_source()
        print(json.dumps({"scene": scene["name"], "offline": args.offline,
                          "raw_upload_policy": "anomaly_or_clip_request",
                          "raw_retention_seconds": args.raw_retention_seconds,
                          "policy": asdict(collector.policy), "resumed_after": player.state["cursor"]}), flush=True)
        began = time.monotonic()
        deadline = None
        next_report = 0
        while True:
            wall = time.time_ns() // 1_000_000
            mono = time.monotonic_ns() // 1000
            runtime.tick(wall, mono // 1000)
            player.tick(wall, mono)
            raw_sender.tick(wall)
            if time.monotonic() >= next_report:
                print(json.dumps(dict(admitted=player.counts, source_complete=player.done,
                                      blocked=player.blocked, scheduled=store.scheduled(),
                                      max_lag_ms=player.max_lag_us / 1000,
                                      pending_ack=store.pending(), raw=raw.diagnostics())), flush=True)
                next_report = time.monotonic() + 5
            if player.done:
                # A live-enabled replay also represents the parked vehicle
                # service. Keep accepting interval saves and serving upload
                # status after source EOF; a 30s CLI drain limit must not stop
                # an already authorized archive upload.
                if live is not None and not args.offline and not getattr(args, "exit_after_replay", False):
                    time.sleep(POLL_US / 1_000_000)
                    continue
                if deadline is None:
                    deadline = time.monotonic() + args.drain_timeout
                # Keep command/status processing alive briefly after EOF so the
                # console sees source-ended and pending exports can be sealed.
                ended_notice_sent = live is None or time.monotonic() >= deadline - args.drain_timeout + 6
                if (args.offline or (ended_notice_sent and drained(runtime) and not raw.pending_files()
                                    and (exports is None or not exports.pending()))):
                    break
                if time.monotonic() >= deadline:
                    break
            # Keep a polling interval for small bursts. Catch up in bounded
            # ticks only when an input has already missed an entire interval.
            if not player.has_due_input(time.monotonic_ns() // 1000 - POLL_US):
                time.sleep(POLL_US / 1_000_000)
        uploaded = drained(runtime) and not raw.pending_files() and (exports is None or not exports.pending())
        print(json.dumps(dict(capture_complete=player.done, upload_complete=uploaded,
                              admitted=player.counts, scheduled=store.scheduled(),
                              max_lag_ms=player.max_lag_us / 1000, elapsed_s=time.monotonic() - began,
                              pending_ack=store.pending(), raw=raw.diagnostics())), flush=True)
        return 0 if player.done and (args.offline or uploaded) else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataroot", type=Path, default=Path("data/nuscenes"))
    parser.add_argument("--version", default="v1.0-trainval")
    parser.add_argument("--scene", required=True)
    parser.add_argument("--vehicle", default="vehicle-0001")
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--policy", type=Path)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--signaling-url", help="trusted Spring WebRTC signaling origin")
    parser.add_argument("--live-media-url", help="configured WHIP media origin; live starts only on operator demand")
    parser.add_argument("--exit-after-replay", action="store_true",
                        help="also stop a live-enabled vehicle service after EOF/drain; by default it serves saves until Ctrl-C")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=8883)
    for flag in ("ca", "cert", "key", "object-ca"):
        parser.add_argument(f"--{flag}", type=Path)
    parser.add_argument("--raw-rate-mib", type=int, default=4, help="HTTPS upload bandwidth cap in MiB/s")
    parser.add_argument("--raw-min-segment-ms", type=int, default=1000,
                        help="minimum raw object window in live mode; per-frame fsync is unchanged")
    parser.add_argument("--raw-max-bytes", type=int, default=2 * 1024 ** 3)
    parser.add_argument("--raw-incident-max-bytes", type=int,
                        help="protected incident and export budget; default half the raw budget on first startup, persisted thereafter")
    parser.add_argument("--raw-retention-seconds", type=seconds, default=3600,
                        help="local raw retention time; only requested/incident files are pinned for upload")
    parser.add_argument("--drain-timeout", type=seconds, default=30)
    args = parser.parse_args()
    if args.raw_rate_mib <= 0:
        parser.error("--raw-rate-mib must be positive")
    if args.raw_min_segment_ms < 0:
        parser.error("--raw-min-segment-ms must be nonnegative")
    if args.raw_retention_seconds <= 0:
        parser.error("--raw-retention-seconds must be positive")
    logging.basicConfig(level=logging.INFO)
    from nuscenes.nuscenes import NuScenes
    from nuscenes.can_bus.can_bus_api import NuScenesCanBus
    nusc = NuScenes(version=args.version, dataroot=str(args.dataroot), verbose=False)
    scene = next((s for s in nusc.scene if s["name"] == args.scene), None)
    if scene is None:
        parser.error("unknown scene")
    can = NuScenesCanBus(str(args.dataroot)) if (args.dataroot / "can_bus").is_dir() else None
    try:
        return run(args, nusc, scene, can)
    except KeyboardInterrupt:
        return 130
    except (ValueError, OSError) as exc:
        parser.exit(2, f"replay_nuscenes: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
