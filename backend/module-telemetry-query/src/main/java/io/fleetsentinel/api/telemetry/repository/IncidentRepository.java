package io.fleetsentinel.api.telemetry.repository;

import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import io.fleetsentinel.api.telemetry.model.AlertMessage;
import io.fleetsentinel.api.telemetry.model.Incident.Position;
import io.fleetsentinel.api.telemetry.model.Incident.Sample;
import io.fleetsentinel.api.telemetry.model.Incident;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class IncidentRepository {
    // An at-least-once retry keeps the incident ID. Retain the first measured decision time.
    private static final String INCIDENTS = """
            SELECT event_id, vehicle_id, kind, event_time_ms,
                   min(detected_at_ms) AS detected, argMin(message, detected_at_ms) AS reason,
                   argMinIf(boot_id, detected_at_ms, boot_id != '') AS boot,
                   argMinIf(tuple(latitude, longitude, location), detected_at_ms,
                            abs(latitude) <= 90 AND abs(longitude) <= 180) AS fix,
                   fix.1 AS lat, fix.2 AS lon, fix.3 AS region
            FROM fleet.operational_alerts_raw
            WHERE kind IN (:incidentKinds)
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

    public void insert(AlertMessage alert) {
        jdbc.sql("""
                INSERT INTO fleet.operational_alerts_raw
                    (vehicle_id, event_id, kind, event_time_ms, detected_at_ms, message, boot_id, location, latitude, longitude)
                VALUES (:vehicle, :id, :kind, :time, :detected, :message, :boot, :region, :lat, :lon)
                """)
                .param("vehicle", alert.vehicleId())
                .param("id", alert.eventId())
                .param("kind", alert.type().name())
                .param("time", alert.eventTimeMs())
                .param("detected", alert.detectedAtMs())
                .param("message", alert.message())
                .param("boot", alert.bootId() == null ? "" : alert.bootId())
                .param("region", alert.location() == null ? "" : alert.location())
                .param("lat", alert.latitude(), java.sql.Types.DOUBLE)
                .param("lon", alert.longitude(), java.sql.Types.DOUBLE)
                .update();
    }

    public List<Incident> find(Instant from, Instant until, Type type, String vehicleId, int limit, long offset) {
        return jdbc.sql(INCIDENTS.formatted("""
                event_time_ms >= :from AND event_time_ms < :until
                    AND (:kind = '' OR kind = :kind) AND (:vehicle = '' OR vehicle_id = :vehicle)
                """))
                .param("incidentKinds", Type.INCIDENT_NAMES)
                .param("from", from.toEpochMilli()).param("until", until.toEpochMilli())
                .param("vehicle", vehicleId == null ? "" : vehicleId)
                .param("kind", type == null ? "" : type.name())
                .param("limit", limit).param("offset", offset)
                .query(INCIDENT).list();
    }

    public Optional<Incident> findById(String eventId) {
        return jdbc.sql(INCIDENTS.formatted("event_id = :eventId"))
                .param("incidentKinds", Type.INCIDENT_NAMES)
                .param("eventId", eventId).param("limit", 1).param("offset", 0)
                .query(INCIDENT).optional();
    }

    public List<Sample> samples(Incident event, String channel, String measure, long from, long until) {
        return jdbc.sql(SAMPLES)
                .param("measure", measure).param("vehicle", event.vehicleId()).param("channel", channel)
                .param("boot", event.bootId())
                .param("from", from).param("until", until)
                .query((rs, row) -> new Sample(rs.getLong("time_ms"), rs.getDouble("value"))).list();
    }

    public Optional<String> uniqueBootId(Incident event, String sourceChannel) {
        return jdbc.sql("""
                SELECT any(boot_id) FROM fleet.signals
                WHERE vehicle_id = :vehicle AND channel = :channel
                  AND sensor_time >= fromUnixTimestamp64Milli(:time, 'UTC')
                  AND sensor_time < fromUnixTimestamp64Milli(:time + 1, 'UTC')
                HAVING uniqExact(boot_id) = 1
                """).param("vehicle", event.vehicleId()).param("channel", sourceChannel)
                .param("time", event.eventTimeMs()).query(String.class).optional();
    }

    public List<Position> positions(Incident event, String boot, long from) {
        return jdbc.sql("""
                SELECT toUnixTimestamp64Milli(sensor_time) AS ms, lat, lon, values_str['location'] AS region
                FROM fleet.signals
                WHERE vehicle_id = :vehicle AND boot_id = :boot AND channel = 'ego_pose'
                  AND sensor_time >= fromUnixTimestamp64Milli(:from, 'UTC')
                  AND sensor_time < fromUnixTimestamp64Milli(:time + 1, 'UTC')
                  AND abs(lat) <= 90 AND abs(lon) <= 180
                ORDER BY sensor_time DESC, seq DESC LIMIT 1 BY intDiv(toUnixTimestamp64Milli(sensor_time), 200)
                """).param("vehicle", event.vehicleId()).param("boot", boot)
                .param("from", from).param("time", event.eventTimeMs())
                .query((rs, row) -> new Position(rs.getLong("ms"), rs.getDouble("lat"),
                        rs.getDouble("lon"), rs.getString("region"))).list().reversed();
    }
}
