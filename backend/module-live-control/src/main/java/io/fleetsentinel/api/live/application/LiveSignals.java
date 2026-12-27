package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.dto.FleetSnapshot.Vehicle;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Recent status and event samples ordered by capture time for the video overlay. */
public final class LiveSignals {
    record Sample(long sensor_us, double value, String unit) {}
    private record Position(long sensorUs, long receivedMs, double lat, double lon,
                            String source, String location, String sceneName) {}

    private static final long WINDOW_US = 8_000_000;
    private static final int MAX_SAMPLES = 1024;
    private static final Comparator<Sample> BY_TIME = Comparator.comparingLong(Sample::sensor_us);
    private final LinkedHashMap<String, Map<String, List<Sample>>> vehicles = new LinkedHashMap<>();
    private final LinkedHashMap<String, Position> positions = new LinkedHashMap<>();
    private final int limit;
    private final Clock clock;

    public LiveSignals() {
        this(1000, Clock.systemUTC());
    }

    LiveSignals(int limit, Clock clock) {
        if (limit < 1) throw new IllegalArgumentException("Expected a positive vehicle limit");
        this.limit = limit;
        this.clock = clock;
    }

    synchronized Map<String, Object> observe(TelemetryEnvelope envelope) {
        var batch = envelope.data();
        if ("history".equals(batch.getStream())) return Map.of();
        String vehicle = batch.getVehicleId();
        var changes = new HashMap<String, List<Sample>>();
        for (var record : batch.getRecordsList()) {
            if (!record.hasSignal()) continue;
            var signal = record.getSignal();
            long stamp = signal.getSensorTime();
            if (stamp <= 0) continue;
            var values = signal.getValuesNumMap();
            switch (signal.getChannel()) {
                case "fleet_status" -> {
                    add(vehicle, changes, stamp, "speed", values.get("speed_mps"), "m/s");
                    add(vehicle, changes, stamp, "steering", values.get("steering_rad"), "rad");
                    add(vehicle, changes, stamp, "brake", values.get("brake_command"), "command");
                }
                case "vehicle_monitor" -> {
                    add(vehicle, changes, stamp, "speed", values.get("vehicle_speed"), "km/h");
                    add(vehicle, changes, stamp, "steering", values.get("steering"), "°");
                    add(vehicle, changes, stamp, "brake", values.get("brake"), "bar");
                }
                case "steeranglefeedback" -> add(vehicle, changes, stamp, "steering", values.get("value"), "rad");
                case "ego_pose" -> {
                    updatePosition(vehicle, signal);
                    add(vehicle, changes, stamp, "speed", values.get("speed_mps"), "m/s");
                }
                case "pose" -> {
                    var velocity = signal.getValuesVecMap().get("vel");
                    if (velocity == null || velocity.getValuesCount() == 0) continue;
                    double speed = 0;
                    for (double component : velocity.getValuesList()) speed = Math.hypot(speed, component);
                    add(vehicle, changes, stamp, "speed", speed, "m/s");
                }
            }
        }
        return new HashMap<>(changes);
    }

    private void updatePosition(String vehicle, VehicleSignal signal) {
        double lat = signal.getValuesNumOrDefault("lat", Double.NaN);
        double lon = signal.getValuesNumOrDefault("lon", Double.NaN);
        if (!(Math.abs(lat) <= 90 && Math.abs(lon) <= 180)) return;
        var previous = positions.get(vehicle);
        if (previous != null && previous.sensorUs() >= signal.getSensorTime()) return;
        positions.putLast(vehicle, new Position(signal.getSensorTime(), clock.millis(), lat, lon,
                signal.getValuesStrOrDefault("source", ""), signal.getValuesStrOrDefault("location", ""),
                signal.getValuesStrOrDefault("scene_name", signal.getSceneId())));
        if (positions.size() > limit) positions.pollFirstEntry();
    }

    synchronized List<Vehicle> fleet() {
        long now = clock.millis();
        var fleet = new ArrayList<Vehicle>();
        positions.forEach((id, p) -> fleet.add(new Vehicle(id, p.sceneName(), p.location(), p.source(),
                p.sensorUs(), p.lat(), p.lon(), p.receivedMs(), now - p.receivedMs() >= 30_000)));
        fleet.sort(Comparator.comparing(Vehicle::vehicleId));
        return fleet;
    }

    private void add(String vehicle, Map<String, List<Sample>> changes, long stamp,
                     String name, Double value, String unit) {
        if (value == null || !Double.isFinite(value)) return;
        var history = vehicles.computeIfAbsent(vehicle, ignored -> new HashMap<>());
        vehicles.putLast(vehicle, history);
        if (vehicles.size() > limit) vehicles.pollFirstEntry();
        var series = history.computeIfAbsent(name, ignored -> new ArrayList<>());
        if (!series.isEmpty() && stamp < series.getLast().sensor_us() - WINDOW_US) return;

        // QoS 1 can redeliver a batch, and event samples can precede earlier status samples.
        var sample = new Sample(stamp, value, unit);
        int index = Collections.binarySearch(series, sample, BY_TIME);
        if (index >= 0 || (index == -1 && series.size() == MAX_SAMPLES)) return;
        series.add(-index - 1, sample);
        long cutoff = series.getLast().sensor_us() - WINDOW_US;
        int drop = Math.max(0, series.size() - MAX_SAMPLES);
        while (series.get(drop).sensor_us() < cutoff) drop++;
        if (drop > 0) series.subList(0, drop).clear();
        changes.computeIfAbsent(name, ignored -> new ArrayList<>()).add(sample);
    }

    synchronized Map<String, Object> snapshot(String vehicle) {
        var snapshot = new HashMap<String, Object>();
        vehicles.getOrDefault(vehicle, Map.of()).forEach((name, samples) -> snapshot.put(name, List.copyOf(samples)));
        return snapshot;
    }
}
