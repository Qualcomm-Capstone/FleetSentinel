package io.fleetsentinel.api.analytics;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record OperationsReport(
        Instant from, Instant until, String resolution,
        Map<String, Long> totals, List<Bucket> trend, List<Vehicle> vehicles) {

    public record Bucket(Instant start, Map<String, Long> metrics) {}

    public record Vehicle(String vehicleId, Map<String, Long> metrics) {}
}
