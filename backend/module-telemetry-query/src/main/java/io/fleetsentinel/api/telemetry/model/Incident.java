package io.fleetsentinel.api.telemetry.model;

import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import java.util.List;

public record Incident(String eventId, String vehicleId, Type type, long eventTimeMs,
                       Long detectedAtMs, String message, String bootId, String region,
                       Double latitude, Double longitude) {

    public record Page(List<Incident> items, boolean hasMore) {}

    public record Detail(Incident incident, String measure, long fromMs, long untilMs, List<Sample> samples,
                         Position location, List<Position> trail) {}

    public record Position(long timeMs, double lat, double lon, String region) {}

    public record Sample(long timeMs, double value) {}
}
