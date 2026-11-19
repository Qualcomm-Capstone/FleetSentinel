import { expect, test } from "vitest";
import { mergeSignals, signalAt, signalTrace } from "../liveSignals";

test("only matches an observation at or before the displayed capture time", () => {
  const history = [
    { sensor_us: 1_000_000, value: 12, unit: "m/s" },
    { sensor_us: 3_000_000, value: 7, unit: "m/s" },
  ];
  expect(signalAt(history, 999_999)).toBeUndefined();
  expect(signalAt(history, 2_000_000)?.value).toBe(12);
  expect(signalAt(history, 2_500_001)).toBeUndefined();
  expect(signalAt(history, 3_000_000)?.value).toBe(7);
});

test("merges out-of-order MQTT deliveries once and bounds replay history", () => {
  const sample = (sensor_us: number) => ({ sensor_us, value: sensor_us, unit: "bar" });
  const history = mergeSignals({ brake: [sample(1), sample(10_050_000)] },
    { brake: [sample(10_040_000), sample(10_050_000)] });
  expect(history.brake).toEqual([sample(10_040_000), sample(10_050_000)]);
  expect(signalAt(history.brake, 10_045_000)).toEqual(sample(10_040_000));
});

test("draws only observed history through the displayed frame, breaking gaps and unit changes", () => {
  const sample = (sensor_us: number, value: number, unit = "bar") => ({ sensor_us, value, unit });
  const samples = [sample(950_000, 0), sample(1_100_000, 1), sample(1_200_000, 2),
    sample(3_500_000, 3), sample(4_000_000, 4, "command"), sample(5_000_000, 5),
    sample(5_500_000, 6), sample(6_100_000, 999)];
  const path = signalTrace(samples, 6_000_000, "bar");
  expect(path.match(/M/g)).toHaveLength(3);
  expect(path).toBe(signalTrace(samples.slice(0, -1), 6_000_000, "bar"));
  expect(signalTrace([], 6_000_000, "bar")).toBe("");
});
