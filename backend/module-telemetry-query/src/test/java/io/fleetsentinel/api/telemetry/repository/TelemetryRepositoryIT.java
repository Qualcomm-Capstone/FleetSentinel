package io.fleetsentinel.api.telemetry.repository;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.api.telemetry.application.AlertArchiveService;
import io.fleetsentinel.api.telemetry.application.OperationsService;
import io.fleetsentinel.api.telemetry.application.TelemetryQueryService;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Severity;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import io.fleetsentinel.api.telemetry.model.AlertMessage;
import io.fleetsentinel.api.telemetry.model.Incident;
import io.fleetsentinel.api.telemetry.model.OperationsPeriod;
import io.fleetsentinel.api.telemetry.model.PipelineHealth;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** 001-schema.sql을 적용한 일회용 ClickHouse에서만 실행한다. 기존 데이터가 있으면 중단한다. */
class TelemetryRepositoryIT {
    private static GenericContainer<?> database;
    private static TelemetryRepository queries;
    private static OperationsService operations;
    private static TelemetryQueryService telemetry;
    private static JdbcClient jdbc;
    private static final Instant START = Instant.parse("2026-10-27T00:00:00.123456Z");

    @BeforeAll
    static void seedEmptyDatabase() throws Exception {
        // Given: each run owns a fresh container unless an explicit disposable URL is supplied.
        String url = System.getProperty("clickhouse.test.url", "");
        if (url.isBlank()) {
            database = new GenericContainer<>(DockerImageName.parse("clickhouse/clickhouse-server:26.3"))
                    .withEnv("CLICKHOUSE_SKIP_USER_SETUP", "1")
                    .withExposedPorts(8123)
                    .withCopyFileToContainer(MountableFile.forHostPath(System.getProperty("clickhouse.test.schema")),
                            "/tmp/fleetsentinel-schema.sql")
                    .waitingFor(Wait.forHttp("/ping").forPort(8123));
            database.start();
            var schema = database.execInContainer("clickhouse-client", "--multiquery",
                    "--queries-file", "/tmp/fleetsentinel-schema.sql");
            assertThat(schema.getExitCode()).as("ClickHouse schema: %s", schema.getStderr()).isZero();
            url = "jdbc:ch://" + database.getHost() + ":" + database.getMappedPort(8123) + "/fleet";
        }
        jdbc = JdbcClient.create(new DriverManagerDataSource(
                url, "default", ""));
        queries = new TelemetryRepository(jdbc);
        telemetry = new TelemetryQueryService(queries);
        operations = new OperationsService(new OperationsRepository(jdbc), new IncidentRepository(jdbc));
        assertThat(telemetry.health().counts()).isEqualTo(new PipelineHealth.Counts(0, 0, 0));
        assertThat(queries.timeRange()).isNull();
        assertThat(queries.nextRecordAfter(START)).isNull();
        jdbc.sql("""
                INSERT INTO fleet.signals_raw
                    (vehicle_id, boot_id, seq, scene_id, channel, sensor_time, log_time,
                     values_num, values_vec, values_str, lat, lon)
                VALUES
                    ('v1','boot',1,'scene','ego_pose','2026-10-27 00:00:00.123456','2026-10-27 00:00:00.123456',
                     {'speed':1.5},{'translation':[1.0,2.0,3.0]},{'location':'test'},0.0,103.0),
                    ('v1','boot',3,'scene','ego_pose','2026-10-27 00:00:01.123456','2026-10-27 00:00:01.123456',
                     {'speed':2.5},{'translation':[4.0,5.0,6.0]},{'location':'test'},1.0,104.0),
                    ('v1','boot',3,'scene','ego_pose','2026-10-27 00:00:01.123456','2026-10-27 00:00:01.123456',
                     {'speed':2.5},{'translation':[4.0,5.0,6.0]},{'location':'test'},1.0,104.0),
                    ('v1','boot',5,'scene','ego_pose','2026-10-27 00:00:00.623456','2026-10-27 00:00:02.123456',
                     {},{},{'location':'test'},2.0,105.0)
                """).update();
        jdbc.sql("""
                INSERT INTO fleet.perception_raw
                    (vehicle_id, boot_id, seq, scene_id, sample_id, sensor_time, category,
                     center_x, center_y, size_w, size_l, rot_z, visibility, num_lidar_pts)
                VALUES ('v1','boot',10,'scene','sample','2026-10-27 00:00:00.123456','vehicle.car',
                        1.23456,2.34567,3.0,4.0,0.0,'v0-40',0)
                """).update();
        jdbc.sql("""
                INSERT INTO fleet.segments_raw
                    (vehicle_id, boot_id, seq, segment_id, blob_uri, t_start, t_end,
                     sensor_channels, size_bytes, sample_count, state)
                VALUES ('v1','boot',11,'clip','s3://test/clip',
                        '2026-10-27 00:00:00.123456','2026-10-27 00:00:02.123456',['CAM','LIDAR'],1024,2,'UPLOADED')
                """).update();
    }

    @AfterAll
    static void stopDatabase() {
        if (database != null) database.stop();
    }

    @Test
    void latestPositionUsesObservationTimeAndFinalView() {
        // When
        var vehicles = queries.vehicles();
        // Then
        assertThat(vehicles).hasSize(1);
        assertThat(vehicles.getFirst().recordCount()).isEqualTo(3);
        assertThat(vehicles.getFirst().home()).containsExactly(1.0, 104.0);
        assertThat(vehicles.getFirst().durationMs()).isEqualTo(1000);
    }

    @Test
    void signalWindowPreservesUtcBoundariesAndLimits() {
        // When
        var samples = queries.signalsBetween(START, START.plusSeconds(1), 10);
        // Then
        assertThat(samples).extracting(sample -> sample.seq()).containsExactly(5L, 3L);
        assertThat(samples.getLast().values()).containsEntry("speed", 2.5);
        assertThat(samples.getLast().time()).isEqualTo(START.plusSeconds(1).toEpochMilli());
        assertThat(queries.signalsBetween(START, START.plusSeconds(1), 1)).hasSize(1);
        assertThat(queries.timeRange().start()).isEqualTo(START);
        assertThat(queries.timeRange().end()).isEqualTo(START.plusSeconds(1));
        assertThat(queries.nextRecordAfter(START)).isEqualTo(START.plusMillis(500));
        assertThat(queries.nextRecordAfter(START.plusSeconds(1))).isNull();
    }

    @Test
    void perceptionAndClipArraysMapToTypedResponses() {
        // When
        var frame = queries.perceptionBetween(START.minusNanos(1000), START, 10).getFirst();
        var clip = queries.clips(10).getFirst();
        // Then
        assertThat(frame.classes()).containsEntry("car", 1);
        assertThat(frame.zeroLidarCount()).isEqualTo(1);
        assertThat(frame.boxes().getFirst().center()).containsExactly(1.2346, 2.3457);
        assertThat(frame.boxes().getFirst().category()).isEqualTo("car");
        assertThat(clip.sensorChannels()).containsExactly("CAM", "LIDAR");
        assertThat(clip.durationSeconds()).isEqualTo(2.0);
    }

    @Test
    void healthCountsUniqueRowsAndSequenceGaps() {
        // When
        var health = telemetry.health();
        // Then
        assertThat(health.counts()).isEqualTo(new PipelineHealth.Counts(3, 1, 1));
        assertThat(health.totalMissing()).isEqualTo(2);
        assertThat(health.duplicatePressure()).hasSize(3);
    }

    @Test
    void archivedAlertIsReadableAsOneIncidentAfterRetries() {
        Instant bucket = Instant.now().minus(8, ChronoUnit.DAYS).truncatedTo(ChronoUnit.HOURS);
        long time = bucket.plusSeconds(30).toEpochMilli();
        var alert = new AlertMessage("exit-1", Type.ODD_EXITED, Severity.WARNING, "incident-av", "boot-1",
                1L, time, time + 10, "map", 1.0, 2.0, "exit");
        var archive = new AlertArchiveService(new IncidentRepository(jdbc));
        archive.archive(alert);
        archive.archive(alert);

        var page = operations.incidents(OperationsPeriod.DAYS_7, bucket, null, Type.ODD_EXITED, 0);
        assertThat(page.items()).singleElement().satisfies(event -> {
            assertThat(event.eventId()).isEqualTo(alert.eventId());
            assertThat(event.detectedAtMs()).isEqualTo(alert.detectedAtMs());
            assertThat(event.message()).isEqualTo("exit");
        });
        var detail = operations.incident(alert.eventId());
        assertThat(detail.incident()).isEqualTo(page.items().getFirst());
        assertThat(detail.location()).isEqualTo(new Incident.Position(time, 1.0, 2.0, "map"));
        assertThat(detail.samples()).isEmpty();
        assertThat(detail.trail()).isEmpty();
    }

    @Test
    void archiveQueryAndClickHouseRollupUseTheSameIncidentTypes() {
        // 시드 데이터 및 다른 테스트의 보고 기간과 겹치지 않는 시간 창에 모든 유형을 직접 넣는다.
        Instant from = Instant.now().plus(1, ChronoUnit.DAYS).truncatedTo(ChronoUnit.HOURS);
        Instant until = from.plus(1, ChronoUnit.HOURS);
        for (Type type : Type.values()) {
            jdbc.sql("""
                    INSERT INTO fleet.operational_alerts_raw (vehicle_id, event_id, kind, event_time_ms)
                    VALUES ('type-check', :id, :kind, :time)
                    """).param("id", "type-" + type).param("kind", type.name()).param("time", from.toEpochMilli()).update();
        }
        var incidents = new IncidentRepository(jdbc).find(from, until, null, "type-check", 50, 0);
        assertThat(incidents).extracting(event -> event.type().name())
                .containsExactlyInAnyOrderElementsOf(Type.INCIDENT_NAMES);
        var metrics = new OperationsRepository(jdbc);
        for (var resolution : new ChronoUnit[]{ChronoUnit.MINUTES, ChronoUnit.HOURS}) {
            assertThat(metrics.metrics(from, until, resolution).totals().keySet())
                    .containsExactlyInAnyOrderElementsOf(Type.INCIDENT_NAMES);
        }
    }

    @Test
    void operationsDeduplicateRetriesAndRollOldHoursIntoOneDay() {
        Instant now = Instant.now();
        Instant oldDay = now.truncatedTo(ChronoUnit.DAYS).minus(40, ChronoUnit.DAYS);
        long morning = oldDay.plus(9, ChronoUnit.HOURS).toEpochMilli();
        long afternoon = oldDay.plus(15, ChronoUnit.HOURS).toEpochMilli();
        for (long time : new long[] {morning, afternoon, morning}) {
            jdbc.sql("""
                    INSERT INTO fleet.operational_alerts_raw (vehicle_id, event_id, kind, event_time_ms)
                    VALUES ('operations-av', :event_id, 'UNPLANNED_STOP', :event_time)
                    """).param("event_id", "stop-" + time).param("event_time", time).update();
        }
        var before = operations.report(OperationsPeriod.DAYS_365, now);
        assertThat(before.totals()).containsEntry("UNPLANNED_STOP", 2L);
        assertThat(operations.report(OperationsPeriod.DAYS_7, now).totals()).doesNotContainKey("UNPLANNED_STOP");

        jdbc.sql("OPTIMIZE TABLE fleet.operational_rollup FINAL").update();
        assertThat(jdbc.sql("""
                SELECT count() FROM fleet.operational_rollup
                WHERE vehicle_id = 'operations-av' AND hour_utc = day_utc
                """).query(Long.class).single()).isEqualTo(1L);
        assertThat(operations.report(OperationsPeriod.DAYS_365, now)).isEqualTo(before);
    }

    @Test
    void recentHourKeepsMinuteBoundariesAndDeduplicatesObservationsAndAlerts() {
        Instant lastMinute = Instant.now().truncatedTo(ChronoUnit.DAYS);
        Instant firstMinute = lastMinute.minus(59, ChronoUnit.MINUTES);
        Instant recentMinute = lastMinute.minus(1, ChronoUnit.MINUTES);
        long[] eventTimes = {
                firstMinute.toEpochMilli() - 1,
                recentMinute.toEpochMilli() + 123,
                recentMinute.toEpochMilli() + 123,
                lastMinute.toEpochMilli() + 321,
                lastMinute.plus(1, ChronoUnit.MINUTES).toEpochMilli(),
        };
        for (long time : eventTimes) {
            jdbc.sql("""
                    INSERT INTO fleet.operational_alerts_raw (vehicle_id, event_id, kind, event_time_ms)
                    VALUES ('minute-av', :id, 'SENSOR_FAULT', :time)
                    """).param("id", "fault-" + time).param("time", time).update();
        }
        for (Instant minute : new Instant[]{firstMinute.minusSeconds(60), recentMinute, recentMinute, lastMinute}) {
            jdbc.sql("""
                    INSERT INTO fleet.operational_rollup
                        (day_utc, vehicle_id, metric, hour_utc, observed_minutes)
                    SELECT toStartOfDay(stamp), 'minute-av', 'STATUS_MINUTE', toStartOfHour(stamp),
                           groupBitmapState(toUInt32(intDiv(toUnixTimestamp(stamp), 60)))
                    FROM (SELECT toDateTime(:epoch, 'UTC') AS stamp)
                    GROUP BY stamp
                    """).param("epoch", minute.getEpochSecond()).update();
        }

        var report = operations.report(OperationsPeriod.HOURS_1, lastMinute.plusSeconds(17));

        assertThat(report.resolution()).isEqualTo("minute");
        assertThat(report.from()).isEqualTo(firstMinute);
        assertThat(report.until()).isEqualTo(lastMinute.plusSeconds(60));
        assertThat(report.trend()).hasSize(60);
        assertThat(report.trend().getFirst().start()).isEqualTo(firstMinute);
        assertThat(report.trend().getFirst().metrics()).isEmpty();
        assertThat(report.trend().get(58).metrics()).containsEntry("SENSOR_FAULT", 1L)
                .containsEntry("STATUS_MINUTE", 1L);
        assertThat(report.trend().getLast().metrics()).isEqualTo(report.trend().get(58).metrics());
        assertThat(report.totals()).containsEntry("SENSOR_FAULT", 2L).containsEntry("STATUS_MINUTE", 2L);
        assertThat(report.vehicles()).singleElement().satisfies(vehicle -> {
            assertThat(vehicle.vehicleId()).isEqualTo("minute-av");
            assertThat(vehicle.metrics()).isEqualTo(report.totals());
        });
    }

}
