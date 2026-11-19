export interface LiveSignal {
  sensor_us: number;
  value: number;
  unit: string;
}

export const signalLabels = { speed: "속도", steering: "조향", brake: "제동" } as const;
export type SignalName = keyof typeof signalLabels;
export type LiveSignals = Partial<Record<SignalName, LiveSignal[]>>;

// Match the bounded history used for reconnect snapshots at the control service.
export function mergeSignals(history: LiveSignals, updates: LiveSignals): LiveSignals {
  const next = { ...history };
  for (const key of Object.keys(updates) as SignalName[]) {
    const byTime = new Map((history[key] ?? []).map(sample => [sample.sensor_us, sample]));
    for (const sample of updates[key] ?? []) byTime.set(sample.sensor_us, sample);
    const ordered = Array.from(byTime.values()).sort((a, b) => a.sensor_us - b.sensor_us);
    const newest = ordered.at(-1)?.sensor_us ?? 0;
    next[key] = ordered.slice(-1024).filter(sample => sample.sensor_us >= newest - 8_000_000);
  }
  return next;
}

export function signalAt(samples: LiveSignal[] | undefined, captureUs: number): LiveSignal | undefined {
  if (!samples) return;
  for (let i = samples.length - 1; i >= 0; i--) {
    const sample = samples[i]!;
    if (sample.sensor_us <= captureUs) {
      return captureUs - sample.sensor_us <= 1_500_000 ? sample : undefined;
    }
  }
}

export function displayMeasurement(sample: LiveSignal) {
  switch (sample.unit) {
    case "m/s": return { value: sample.value * 3.6, unit: "km/h" };
    case "rad": return { value: sample.value * 180 / Math.PI, unit: "°" };
    case "command": return { value: sample.value * 100, unit: "% 지령" };
    default: return { value: sample.value, unit: sample.unit };
  }
}

/** A five-second step trace in display units. Leave unobserved ends and gaps empty. */
export function signalTrace(samples: LiveSignal[], captureUs: number, unit: string): string {
  const start = captureUs - 5_000_000;
  const points = [];
  let low = 0, high = 0, previous = -Infinity;
  for (const sample of samples) {
    if (sample.sensor_us > captureUs) break;
    if (sample.sensor_us < start) continue;
    const reading = displayMeasurement(sample);
    if (reading.unit !== unit) {
      previous = -Infinity;
      continue;
    }
    points.push({ x: (sample.sensor_us - start) / 50_000, value: reading.value,
      gap: sample.sensor_us - previous > 1_500_000 });
    previous = sample.sensor_us;
    low = Math.min(low, reading.value);
    high = Math.max(high, reading.value);
  }
  // Keep small fluctuations readable without magnifying sensor noise.
  const range = Math.max(high - low, unit === "% 지령" ? 100 : 5);
  return points.map(({ x, value, gap }) => {
    const y = (28 - (value - low) * 24 / range).toFixed(2);
    return gap ? `M${x.toFixed(2)},${y}` : `H${x.toFixed(2)}V${y}`;
  }).join(" ");
}
