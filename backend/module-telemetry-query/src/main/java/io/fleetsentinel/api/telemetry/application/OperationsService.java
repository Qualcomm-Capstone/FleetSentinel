package io.fleetsentinel.api.telemetry.application;

import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import io.fleetsentinel.api.telemetry.model.Incident.Position;
import io.fleetsentinel.api.telemetry.model.Incident;
import io.fleetsentinel.api.telemetry.model.OperationsPeriod;
import io.fleetsentinel.api.telemetry.model.OperationsReport.Bucket;
import io.fleetsentinel.api.telemetry.model.OperationsReport.Vehicle;
import io.fleetsentinel.api.telemetry.model.OperationsReport;
import io.fleetsentinel.api.telemetry.repository.IncidentRepository;
import io.fleetsentinel.api.telemetry.repository.OperationsRepository;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OperationsService {
    private static final int PAGE_SIZE = 25;
    private static final int MAX_PAGE = 10_000;
    private static final long CONTEXT_MS = 20_000;
    private static final long MAX_DETECTION_DELAY_MS = 180_000;

    private final OperationsRepository operations;
    private final IncidentRepository incidents;

    public OperationsReport report(OperationsPeriod period) {
        return report(period, Instant.now());
    }

    public OperationsReport report(OperationsPeriod period, Instant now) {
        var resolution = period.getResolution();
        Instant until = now.truncatedTo(resolution).plus(1, resolution);
        Instant from = until.minus(period.getWindow());
        var metrics = operations.metrics(from, until, resolution);
        var trend = new ArrayList<Bucket>();
        for (Instant bucket = from; bucket.isBefore(until); bucket = bucket.plus(1, resolution)) {
            trend.add(new Bucket(bucket, metrics.byBucket().getOrDefault(bucket, Map.of())));
        }
        var vehicles = metrics.byVehicle().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> new Vehicle(e.getKey(), e.getValue())).toList();
        return new OperationsReport(from, until, period.getResolutionName(), metrics.totals(), trend, vehicles);
    }

    public Incident.Page incidents(OperationsPeriod period, Instant start, String vehicleId, Type type, int page) {
        if (page < 0 || page > MAX_PAGE || start.isBefore(Instant.EPOCH)) {
            throw new InvalidIncidentQuery("Invalid incident bucket or page");
        }
        if (vehicleId != null && vehicleId.isBlank()) {
            throw new InvalidIncidentQuery("Empty vehicle ID");
        }
        Instant until;
        try {
            until = vehicleId == null ? period.bucketEnd(start) : period.windowEnd(start);
        } catch (IllegalArgumentException e) {
            throw new InvalidIncidentQuery(e.getMessage());
        }
        var events = incidents.find(start, until, type, vehicleId, PAGE_SIZE + 1, (long) page * PAGE_SIZE);
        return new Incident.Page(events.stream().limit(PAGE_SIZE).toList(), events.size() > PAGE_SIZE);
    }

    public Incident.Detail incident(String eventId) {
        Incident event = incidents.findById(eventId)
                .orElseThrow(IncidentNotFound::new);
        String measure = switch (event.type()) {
            case ODD_EXITED -> "lon";
            case SENSOR_FAULT -> "sensor_healthy";
            default -> "speed_mps";
        };
        String channel = event.type() == Type.ODD_EXITED ? "ego_pose" : "fleet_status";
        long from = event.eventTimeMs() - CONTEXT_MS;
        long detected = event.detectedAtMs() == null ? event.eventTimeMs() : event.detectedAtMs();
        long until = Math.clamp(detected, event.eventTimeMs(), event.eventTimeMs() + MAX_DETECTION_DELAY_MS)
                + CONTEXT_MS;
        var samples = incidents.samples(event, channel, measure, from, until);
        var trail = positions(event, channel, from);
        Position location = trail.isEmpty() ? null : trail.getLast();
        if (event.latitude() != null && event.longitude() != null) {
            location = new Position(event.eventTimeMs(), event.latitude(), event.longitude(), event.region());
        }
        return new Incident.Detail(event, measure, from, until, samples, location, trail);
    }

    private List<Position> positions(Incident event, String channel, long from) {
        // 구버전 이벤트에는 boot_id가 없다. 원본 신호의 운행이 하나로 특정될 때만 궤적을 조회한다.
        String boot = event.bootId();
        if (boot == null || boot.isEmpty()) {
            boot = incidents.uniqueBootId(event, channel).orElse("");
            if (boot.isEmpty()) return List.of();
        }
        return incidents.positions(event, boot, from);
    }

    public static final class InvalidIncidentQuery extends IllegalArgumentException {
        public InvalidIncidentQuery(String message) {
            super(message);
        }
    }

    public static final class IncidentNotFound extends RuntimeException {}
}
