package io.fleetsentinel.api.telemetry.model;

import java.time.Instant;

public record TimeRange(Instant start, Instant end) {}
