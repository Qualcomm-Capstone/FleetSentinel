package io.fleetsentinel.api.analytics;

import io.fleetsentinel.api.analytics.OperationsReport.Bucket;
import io.fleetsentinel.api.analytics.OperationsReport.Vehicle;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
@RequiredArgsConstructor
public class OperationsQueries {
    private static final String GROUPED = """
            WITH toDateTime(:from, 'UTC') AS from_time, toDateTime(:until, 'UTC') AS until_time
            SELECT GROUPING(bucket, vehicle_id) AS scope, toUnixTimestamp(bucket) AS start_epoch,
                   vehicle_id, metric, sum(bucket_count) AS total
            FROM (
                %s
            )
            GROUP BY GROUPING SETS ((bucket, metric), (vehicle_id, metric), (metric))
            """;

    private static final String ROLLUP = """
            SELECT %s AS bucket, vehicle_id, metric,
                   uniqExactMerge(event_ids) + groupBitmapMerge(observed_minutes) AS bucket_count
            FROM fleet.operational_rollup
            WHERE day_utc >= toStartOfDay(from_time) AND day_utc < until_time
                AND %s >= from_time AND %s < until_time
            GROUP BY bucket, vehicle_id, metric
            """;

    // The hourly rollup retains exact observed minutes, but not event times within an hour.
    private static final String MINUTE_BUCKETS = """
            SELECT toStartOfMinute(fromUnixTimestamp64Milli(toInt64(event_time_ms), 'UTC')) AS bucket,
                   vehicle_id, kind AS metric, uniqExact(event_id) AS bucket_count
            FROM fleet.operational_alerts_raw
            WHERE event_time_ms >= toUnixTimestamp(from_time) * 1000
                AND event_time_ms < toUnixTimestamp(until_time) * 1000
                AND kind IN ('ODD_EXITED', 'UNPLANNED_STOP', 'SENSOR_FAULT', 'TELEMETRY_STALE')
            GROUP BY bucket, vehicle_id, metric
            UNION ALL
            SELECT toDateTime(toUInt64(observed_minute) * 60, 'UTC') AS bucket,
                   vehicle_id, metric, toUInt64(1) AS bucket_count
            FROM (
                SELECT vehicle_id, metric, arrayJoin(bitmapToArray(minutes)) AS observed_minute
                FROM (
                    SELECT vehicle_id, metric, groupBitmapMergeState(observed_minutes) AS minutes
                    FROM fleet.operational_rollup
                    WHERE day_utc >= toStartOfDay(from_time) AND day_utc < until_time
                        AND hour_utc >= toStartOfHour(from_time) AND hour_utc < until_time
                        AND metric IN ('ACTIVE_MINUTE', 'STATUS_MINUTE')
                    GROUP BY vehicle_id, metric
                )
                WHERE observed_minute >= intDiv(toUnixTimestamp(from_time), 60)
                    AND observed_minute < intDiv(toUnixTimestamp(until_time), 60)
            )
            """;

    private final JdbcClient jdbc;

    public OperationsReport report(Period period, Instant now) {
        String buckets = switch (period.resolution) {
            case MINUTES -> MINUTE_BUCKETS;
            case HOURS -> ROLLUP.formatted("hour_utc", "hour_utc", "hour_utc");
            case DAYS -> ROLLUP.formatted("day_utc", "day_utc", "day_utc");
            default -> throw new IllegalStateException("Unexpected operations resolution");
        };
        Instant until = now.truncatedTo(period.resolution).plus(1, period.resolution);
        Instant from = until.minus(period.window);
        Map<String, Long> totals = new HashMap<>();
        Map<Instant, Map<String, Long>> trend = new LinkedHashMap<>();
        Map<String, Map<String, Long>> vehicles = new HashMap<>();
        for (Instant bucket = from; bucket.isBefore(until); bucket = bucket.plus(1, period.resolution)) {
            trend.put(bucket, new HashMap<>());
        }
        jdbc.sql(GROUPED.formatted(buckets))
                .param("from", from.getEpochSecond())
                .param("until", until.getEpochSecond())
                .query(rs -> {
                    Map<String, Long> metrics = switch (rs.getInt("scope")) {
                        case 1 -> trend.get(Instant.ofEpochSecond(rs.getLong("start_epoch")));
                        case 2 -> vehicles.computeIfAbsent(rs.getString("vehicle_id"), ignored -> new HashMap<>());
                        case 3 -> totals;
                        default -> throw new IllegalStateException("Unexpected operations aggregation scope");
                    };
                    metrics.put(rs.getString("metric"), rs.getLong("total"));
                });
        return new OperationsReport(from, until, period.resolutionName, totals,
                trend.entrySet().stream().map(e -> new Bucket(e.getKey(), e.getValue())).toList(),
                vehicles.entrySet().stream().sorted(Map.Entry.comparingByKey())
                        .map(e -> new Vehicle(e.getKey(), e.getValue())).toList());
    }

    public enum Period {
        HOURS_1(ChronoUnit.MINUTES, "minute", Duration.ofHours(1)),
        HOURS_24(ChronoUnit.HOURS, "hour", Duration.ofHours(24)),
        DAYS_7(ChronoUnit.HOURS, "hour", Duration.ofDays(7)),
        DAYS_30(ChronoUnit.DAYS, "day", Duration.ofDays(30)),
        DAYS_365(ChronoUnit.DAYS, "day", Duration.ofDays(365));

        private final ChronoUnit resolution;
        private final String resolutionName;
        private final Duration window;

        Period(ChronoUnit resolution, String resolutionName, Duration window) {
            this.resolution = resolution;
            this.resolutionName = resolutionName;
            this.window = window;
        }

        public Instant windowEnd(Instant start) {
            bucketEnd(start);
            return start.plus(window);
        }

        public Instant bucketEnd(Instant start) {
            if (!start.equals(start.truncatedTo(resolution))) {
                throw new IllegalArgumentException("Start must be aligned to the selected resolution");
            }
            return start.plus(1, resolution);
        }
    }
}
