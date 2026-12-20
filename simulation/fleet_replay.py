"""Finite, paced native-signal replay through the production edge runtime.

One scene per vehicle: no looping or spatial stitching. The source clock is
translated once, preserving intervals across channels. Scheduling uses monotonic
time, while payloads use the corresponding epoch time for downstream queries.
"""
from bisect import bisect_left
from dataclasses import dataclass
import json
import random

from simulation.signal_encoding import signal_row


@dataclass(frozen=True)
class Assignment:
    vehicle_id: str
    scene_name: str
    offset_us: int
    delay_us: int


def assign_vehicles(scenes, count=4, *, seed=42, max_offset_us=5_000_000,
                    ramp_us=3_000_000):
    """Shuffle scenes without replacement before reusing any; seed the phases."""
    if not scenes or not 1 <= count <= 32 or min(max_offset_us, ramp_us) < 0:
        raise ValueError("need scenes, 1..32 vehicles, and nonnegative timing")
    rng = random.Random(seed)
    names = sorted(scenes)
    rng.shuffle(names)
    result = []
    for i in range(count):
        name = names[i % len(names)]
        rows = scenes[name]
        if not rows:
            raise ValueError(f"scene has no native signals: {name}")
        duration = rows[-1].sensor_time - rows[0].sensor_time
        # Retain at least half the available scene even for very short fixtures.
        offset = rng.randint(0, min(max_offset_us, duration // 2))
        delay = round(i * ramp_us / max(1, count - 1))
        result.append(Assignment(f"vehicle-{i + 1:04d}", name, offset, delay))
    return result


class ReplayFeed:
    """Bounded queue feeder. Backpressure postpones input, never skips it."""
    def __init__(self, rows, samples, *, offset_us, epoch_us, start_us):
        if not rows or offset_us < 0:
            raise ValueError("need source rows and a nonnegative offset")
        self.rows, self.samples = rows, samples
        self.source_start_us = rows[0].sensor_time + offset_us
        self.index = bisect_left([row.sensor_time for row in rows], self.source_start_us)
        if self.index == len(rows):
            raise ValueError("replay offset is beyond the scene")
        self.epoch_us, self.start_us = epoch_us, start_us
        self.enqueued = 0
        self.max_lag_us = 0

    @property
    def done(self):
        return self.index == len(self.rows)

    def fill(self, now_us):
        while not self.done and not self.samples.full():
            source = self.rows[self.index]
            relative = source.sensor_time - self.source_start_us
            due = self.start_us + relative
            if due > now_us:
                break
            row = signal_row(source)
            row["sensor_time"] = row["log_time"] = self.epoch_us + relative
            self.samples.put_nowait(json.dumps(row))
            self.max_lag_us = max(self.max_lag_us, now_us - due)
            self.index += 1
            self.enqueued += 1


def drained(runtime):
    return (runtime.samples.empty() and not runtime.pending
            and runtime.store.pending() == 0 and runtime.store.deferred_history() == 0
            and runtime.store.scheduled() == 0)
