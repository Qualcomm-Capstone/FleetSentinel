package io.fleetsentinel.api.telemetry.model;

import java.time.Instant;
import java.util.Map;

/** 집계에 실제로 나타난 시점과 차량만 담는다. */
public record OperationsMetrics(
        Map<String, Long> totals,
        Map<Instant, Map<String, Long>> byBucket,
        Map<String, Map<String, Long>> byVehicle) {}
