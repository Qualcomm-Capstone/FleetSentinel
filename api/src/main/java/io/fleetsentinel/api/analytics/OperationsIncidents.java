package io.fleetsentinel.api.analytics;

import io.fleetsentinel.api.alert.AlertMessage.Type;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
class OperationsIncidents {
    private static final int PAGE_SIZE = 25;
    private static final long CONTEXT_MS = 20_000;

    // An at-least-once retry keeps the incident ID. Retain the first measured decision time.
    private static final String INCIDENTS = """
            SELECT event_id, vehicle_id, kind, event_time_ms,
                   min(detected_at_ms) AS detected, argMin(message, detected_at_ms) AS reason,
                   argMinIf(boot_id, detected_at_ms, boot_id != '') AS boot,
                   argMinIf(tuple(latitude, longitude, location), detected_at_ms,
                            abs(latitude) <= 90 AND abs(longitude) <= 180) AS fix,
                   fix.1 AS lat, fix.2 AS lon, fix.3 AS region
            FROM fleet.operational_alerts_raw
            WHERE kind IN ('ODD_EXITED', 'UNPLANNED_STOP', 'SENSOR_FAULT', 'TELEMETRY_STALE')
              AND %s
            GROUP BY event_id, vehicle_id, kind, event_time_ms
            ORDER BY event_time_ms DESC, event_id DESC
            LIMIT :limit OFFSET :offset
            """;

    private static final String SAMPLES = """
            SELECT max(toUnixTimestamp64Milli(sensor_time)) AS time_ms,
                   argMax(values_num[:measure], sensor_time) AS value
            FROM fleet.signals
            WHERE vehicle_id = :vehicle AND channel = :channel AND (:boot = '' OR boot_id = :boot)
              AND sensor_time >= fromUnixTimestamp64Milli(:from, 'UTC')
              AND sensor_time <= fromUnixTimestamp64Milli(:until, 'UTC')
              AND mapContains(values_num, :measure) AND isFinite(values_num[:measure])
            GROUP BY intDiv(toUnixTimestamp64Milli(sensor_time), 200)
            ORDER BY time_ms
            """;

    private static final RowMapper<Incident> INCIDENT = (rs, row) -> {
        Number detected = (Number) rs.getObject("detected");
        return new Incident(rs.getString("event_id"), rs.getString("vehicle_id"),
                Type.valueOf(rs.getString("kind")), rs.getLong("event_time_ms"),
                detected == null ? null : detected.longValue(), rs.getString("reason"), rs.getString("boot"),
                rs.getString("region"), (Double) rs.getObject("lat"), (Double) rs.getObject("lon"));
    };

    private final JdbcClient jdbc;

    IncidentPage page(Instant from, Instant until, Type type, String vehicleId, int page) {
        var events = jdbc.sql(INCIDENTS.formatted("""
                event_time_ms >= :from AND event_time_ms < :until
                    AND (:kind = '' OR kind = :kind) AND (:vehicle = '' OR vehicle_id = :vehicle)
                """))
                .param("from", from.toEpochMilli()).param("until", until.toEpochMilli())
                .param("vehicle", vehicleId == null ? "" : vehicleId)
                .param("kind", type == null ? "" : type.name())
                .param("limit", PAGE_SIZE + 1).param("offset", (long) page * PAGE_SIZE)
                .query(INCIDENT).list();
        return new IncidentPage(events.stream().limit(PAGE_SIZE).toList(), events.size() > PAGE_SIZE);
    }

    Optional<IncidentDetail> detail(String eventId) {
        return jdbc.sql(INCIDENTS.formatted("event_id = :eventId"))
                .param("eventId", eventId).param("limit", 1).param("offset", 0)
                .query(INCIDENT).optional().map(this::withSignals);
    }

    private IncidentDetail withSignals(Incident event) {
        String measure = switch (event.type()) {
            case ODD_EXITED -> "lon";
            case SENSOR_FAULT -> "sensor_healthy";
            default -> "speed_mps";
        };
        String channel = event.type() == Type.ODD_EXITED ? "ego_pose" : "fleet_status";
        long from = event.eventTimeMs() - CONTEXT_MS;
        long detected = event.detectedAtMs() == null ? event.eventTimeMs() : event.detectedAtMs();
        long until = Math.min(Math.max(event.eventTimeMs(), detected), event.eventTimeMs() + 180_000) + CONTEXT_MS;
        var samples = jdbc.sql(SAMPLES)
                .param("measure", measure).param("vehicle", event.vehicleId()).param("channel", channel)
                .param("boot", event.bootId())
                .param("from", from).param("until", until)
                .query((rs, row) -> new Sample(rs.getLong("time_ms"), rs.getDouble("value"))).list();
        List<Position> trail = positions(event, channel);
        Position location = trail.isEmpty() ? null : trail.getLast();
        if (event.latitude() != null && event.longitude() != null) {
            location = new Position(event.eventTimeMs(), event.latitude(), event.longitude(), event.region());
        }
        return new IncidentDetail(event, measure, from, until, samples, location, trail);
    }

    private List<Position> positions(Incident event, String sourceChannel) {
        // Older archives omit boot_id. Resolve it only when the original signal identifies one trip.
        String boot = event.bootId();
        if (boot == null || boot.isEmpty()) {
            boot = jdbc.sql("""
                    SELECT any(boot_id) FROM fleet.signals
                    WHERE vehicle_id = :vehicle AND channel = :channel
                      AND sensor_time >= fromUnixTimestamp64Milli(:time, 'UTC')
                      AND sensor_time < fromUnixTimestamp64Milli(:time + 1, 'UTC')
                    HAVING uniqExact(boot_id) = 1
                    """).param("vehicle", event.vehicleId()).param("channel", sourceChannel)
                    .param("time", event.eventTimeMs()).query(String.class).optional().orElse("");
            if (boot.isEmpty()) return List.of();
        }
        return jdbc.sql("""
                SELECT toUnixTimestamp64Milli(sensor_time) AS ms, lat, lon, values_str['location'] AS region
                FROM fleet.signals
                WHERE vehicle_id = :vehicle AND boot_id = :boot AND channel = 'ego_pose'
                  AND sensor_time >= fromUnixTimestamp64Milli(:from, 'UTC')
                  AND sensor_time < fromUnixTimestamp64Milli(:time + 1, 'UTC')
                  AND abs(lat) <= 90 AND abs(lon) <= 180
                ORDER BY sensor_time DESC, seq DESC LIMIT 1 BY intDiv(toUnixTimestamp64Milli(sensor_time), 200)
                """).param("vehicle", event.vehicleId()).param("boot", boot)
                .param("from", event.eventTimeMs() - CONTEXT_MS).param("time", event.eventTimeMs())
                .query((rs, row) -> new Position(rs.getLong("ms"), rs.getDouble("lat"),
                        rs.getDouble("lon"), rs.getString("region"))).list().reversed();
    }

    record Incident(String eventId, String vehicleId, Type type, long eventTimeMs,
                    Long detectedAtMs, String message, String bootId, String region, Double latitude, Double longitude) {}
    record IncidentPage(List<Incident> items, boolean hasMore) {}
    record IncidentDetail(Incident incident, String measure, long fromMs, long untilMs, List<Sample> samples,
                          Position location, List<Position> trail) {}
    record Position(long timeMs, double lat, double lon, String region) {}
    record Sample(long timeMs, double value) {}
}
