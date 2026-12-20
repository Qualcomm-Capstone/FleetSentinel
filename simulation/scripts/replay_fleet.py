#!/usr/bin/env python3
"""Small MQTT fleet: nuScenes native signals -> existing Collector/outbox/ACK.

Run with --dry-run first. Each vehicle plays a single scene once at 1x speed.
No raw clips, perception objects, synthetic anomalies, or broker benchmark.
"""
import argparse
from collections import Counter
from contextlib import ExitStack
from dataclasses import asdict, dataclass
import fcntl
import json
import logging
import math
from pathlib import Path
import sys
import time

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO), str(REPO / "edge")]

from fleetsentinel_ingest.agent.application import EdgeAgent
from fleetsentinel_ingest.agent.config import AgentConfig, MqttSettings
from fleetsentinel_ingest.collection_policy import Policy
from simulation.fleet_replay import ReplayFeed, assign_vehicles


def seconds(value):
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("must be finite and nonnegative")
    return number


def load_scenes(args):
    from nuscenes.nuscenes import NuScenes
    from nuscenes.can_bus.can_bus_api import NuScenesCanBus
    from simulation.nuscenes.nuscenes_source import extract_native_signals

    nusc = NuScenes(version=args.version, dataroot=str(args.dataroot), verbose=False)
    available = {scene["name"]: scene for scene in nusc.scene}
    names = args.scene or sorted(available)[: args.vehicles]
    unknown = set(names) - available.keys()
    if unknown:
        raise ValueError(f"unknown scenes: {sorted(unknown)}")
    can = None
    if (args.dataroot / "can_bus").is_dir():
        can = NuScenesCanBus(dataroot=str(args.dataroot))
    else:
        logging.warning("CAN bus extension absent: only ego_pose will be replayed")
    return {
        name: extract_native_signals(nusc, available[name], "source", can_api=can)
        for name in dict.fromkeys(names)
    }


def run(args, scenes, assignments, policy):
    if args.pki is None:
        raise ValueError("--pki is required unless --dry-run")
    # Check the entire fleet before starting any connection or creating databases.
    for name in ["ca.crt", *[f"{a.vehicle_id}.{ext}" for a in assignments for ext in ("crt", "key")]]:
        if not (args.pki / name).is_file():
            raise ValueError(f"missing MQTT certificate/key: {args.pki / name}")
    args.state_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as resources:
        lock = resources.enter_context((args.state_dir / "replay.lock").open("a"))
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("another fleet runner owns this state directory") from exc
        agents = []
        for assignment in assignments:
            vehicle = assignment.vehicle_id
            config = AgentConfig(
                vehicle,
                args.state_dir / f"{vehicle}.sqlite",
                policy,
                MqttSettings.for_vehicle(args.host, args.port, args.pki, vehicle),
            )
            agents.append(resources.enter_context(EdgeAgent.open(config, start=False)))
        # Use a common epoch after all vehicles have acquired their storage.
        start = time.monotonic_ns() // 1000
        epoch = time.time_ns() // 1000
        vehicles = []
        for assignment, agent in zip(assignments, agents, strict=True):
            feed = ReplayFeed(
                scenes[assignment.scene_name],
                agent.runtime.samples,
                offset_us=assignment.offset_us,
                epoch_us=epoch + assignment.delay_us,
                start_us=start + assignment.delay_us,
            )
            vehicles.append(ReplayVehicle(agent, feed))
        deadline = max(v.end_us for v in vehicles) + round(args.drain_timeout * 1_000_000)
        return play(vehicles, start, deadline)


@dataclass
class ReplayVehicle:
    agent: EdgeAgent
    feed: ReplayFeed
    started: bool = False

    @property
    def end_us(self):
        return self.feed.start_us + self.feed.rows[-1].sensor_time - self.feed.source_start_us

    @property
    def complete(self):
        return self.feed.done and self.agent.drained()

    def tick(self, now):
        if now < self.feed.start_us:
            return
        if not self.started:
            self.agent.start()
            self.started = True
        self.feed.fill(time.monotonic_ns() // 1000)
        self.agent.tick()

    def status(self):
        store = self.agent.store
        return dict(
            vehicle_id=self.agent.config.vehicle,
            source_remaining=len(self.feed.rows) - self.feed.index,
            enqueued=self.feed.enqueued,
            unadmitted=self.agent.runtime.unadmitted,
            pending_ack=store.pending(),
            deferred_history=store.deferred_history(),
            scheduled=store.scheduled(),
            max_enqueue_lag_ms=round(self.feed.max_lag_us / 1000, 3),
        )


def play(vehicles, start, deadline):
    next_report = start
    interrupted = False
    try:
        while True:
            now = time.monotonic_ns() // 1000
            for vehicle in vehicles:
                vehicle.tick(now)
            if now >= next_report:
                print(
                    json.dumps(
                        {
                            "elapsed_s": round((now - start) / 1e6, 1),
                            "vehicles": [v.status() for v in vehicles],
                        }
                    ),
                    flush=True,
                )
                next_report = now + 5_000_000
            if now >= deadline or all(v.complete for v in vehicles):
                break
            time.sleep(0.01)
    except KeyboardInterrupt:
        interrupted = True
    complete = all(v.complete for v in vehicles)
    print(
        json.dumps(
            {"complete": complete, "interrupted": interrupted, "vehicles": [v.status() for v in vehicles]},
            indent=2,
        ),
        flush=True,
    )
    return 130 if interrupted else (0 if complete else 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataroot", type=Path, default=Path("data/nuscenes"))
    parser.add_argument("--version", default="v1.0-mini")
    parser.add_argument("--vehicles", type=int, default=4, choices=range(1, 33), metavar="1..32")
    parser.add_argument("--scene", action="append", help="scene name; repeat to select a pool")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--max-offset", type=seconds, default=5.0, help="maximum source offset in seconds")
    parser.add_argument("--ramp-seconds", type=seconds, default=3.0, help="spread connection/replay starts")
    parser.add_argument(
        "--drain-timeout", type=seconds, default=30.0, help="ACK grace after scheduled scene end"
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=8883)
    parser.add_argument("--pki", type=Path, help="existing per-vehicle MQTT certificates")
    parser.add_argument("--state-dir", type=Path, default=Path("data/fleet-replay"))
    parser.add_argument("--policy", type=Path, help="initial Policy JSON; persisted operator policy wins")
    parser.add_argument(
        "--dry-run", action="store_true", help="inspect assignment without MQTT or database writes"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        policy = Policy(**json.loads(args.policy.read_text())) if args.policy else Policy()
        scenes = load_scenes(args)
        assignments = assign_vehicles(
            scenes,
            args.vehicles,
            seed=args.seed,
            max_offset_us=round(args.max_offset * 1e6),
            ramp_us=round(args.ramp_seconds * 1e6),
        )
        print(
            json.dumps(
                {
                    "seed": args.seed,
                    "policy": asdict(policy),
                    "assignments": [asdict(a) for a in assignments],
                    "scenes": {
                        name: {"samples": len(rows), "channels": dict(Counter(r.channel for r in rows))}
                        for name, rows in scenes.items()
                    },
                },
                indent=2,
            ),
            flush=True,
        )
        return 0 if args.dry_run else run(args, scenes, assignments, policy)
    except (ValueError, OSError) as exc:
        parser.exit(2, f"replay_fleet: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
