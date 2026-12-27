package io.fleetsentinel.api.live.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

public record FleetSnapshot(List<Vehicle> vehicles) {
    public record Vehicle(@JsonProperty("vehicle_id") String vehicleId,
                          @JsonProperty("scene_name") String sceneName,
                          String location, String source, @JsonProperty("sensor_us") long sensorUs,
                          double lat, double lon, @JsonProperty("received_at_ms") long receivedAtMs,
                          boolean stale) {}
}
