package io.fleetsentinel.api.live.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.api.live.dto.LiveRequests.Export;
import io.fleetsentinel.api.live.dto.LiveRequests.Retry;
import io.fleetsentinel.api.live.dto.ViewerSession;
import io.fleetsentinel.api.live.model.LiveCommand.ExportAction;
import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.api.live.model.LiveSyncCommand;
import io.fleetsentinel.api.live.repository.LiveCommandRepository;
import io.fleetsentinel.api.live.repository.LiveSessionRepository;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.ObjectMapper;

class LiveExportsIT extends LivePostgresFixture {
    private static final Clock CLOCK = Clock.fixed(Instant.ofEpochMilli(1_000_000), ZoneOffset.UTC);
    private static final String VEHICLE = "v1";
    private static final ViewerSession VIEWER = viewer("viewer", "CAM_FRONT");
    private static final ViewerSession OTHER = viewer("other", "CAM_FRONT");
    private static final Map<String, Object> BODY = Map.of("request_id", "save-1", "mode", "video",
            "camera", "CAM_FRONT", "start_us", 100L, "end_us", 200L);
    private static final Map<String, Object> COMPLETED = Map.of("request_id", "save-1", "state", "COMPLETED",
            "objects", List.of(Map.of("blob_uri", "s3://fleet-raw/one")));

    private static ViewerSession viewer(String id, String camera) {
        return new ViewerSession(id, VEHICLE, camera, 0, 0, 0, null, null, 0, 0, 0, null, null);
    }

    private LiveCommands commands;
    private LiveExports exports;

    @BeforeEach
    void createExports() {
        commands = new LiveCommands(new LiveCommandRepository(db), tx, new ObjectMapper());
        exports = new LiveExports(commands, CLOCK, () -> {});
    }

    @Test
    void repeatedSaveDoesNotReviveExpiredCommandOrAllowChanges() {
        assertThat(exports.request(VIEWER, Export.from(BODY)).pending()).isTrue();
        var later = Clock.offset(CLOCK, Duration.ofMinutes(5));
        var restarted = new LiveExports(commands, later, () -> {});
        var switched = viewer("viewer", "CAM_BACK");
        assertThat(restarted.request(switched, Export.from(BODY)).pending()).isTrue();
        assertThat(commands.pending(later.millis())).isEmpty();
        assertThat(restarted.status(switched, "save-1").body())
                .isEqualTo(Map.of("request_id", "save-1", "state", "EXPIRED"));
        var changed = new HashMap<>(BODY);
        changed.put("end_us", 201);
        assertThatIllegalArgumentException().isThrownBy(() -> exports.request(VIEWER, Export.from(changed)));
        assertNotFound(() -> exports.request(OTHER, Export.from(BODY)));
    }

    @Test
    void newSavesRequireObservedCameraAndValidPositiveInterval() {
        for (var invalid : List.of(Map.of("camera", "CAM_BACK"), Map.of("mode", "unknown"),
                Map.of("end_us", 60_000_101L), Map.of("start_us", -1), Map.of("start_us", 100.0),
                Map.of("end_us", 100), Map.of("request_id", "bad/command"))) {
            var body = new HashMap<>(BODY);
            body.putAll(invalid);
            assertThatIllegalArgumentException().isThrownBy(() -> exports.request(VIEWER, Export.from(body)));
        }
        assertThat(commands.pending(CLOCK.millis())).isEmpty();
    }

    @Test
    void manualRequestAfterSwitchKeepsIntervalOwnerAndCamera() {
        exports.request(VIEWER, Export.from(BODY));
        var switched = viewer("viewer", "CAM_BACK");
        var body = new HashMap<>(BODY);
        body.put("request_id", "manual");
        body.put("previous_request_id", "save-1");
        assertThat(exports.request(switched, Export.from(body)).pending()).isTrue();
        assertNotFound(() -> exports.request(OTHER, Export.from(body)));
        body.put("request_id", "manual-2");
        body.put("end_us", 201);
        assertThatIllegalArgumentException().isThrownBy(() -> exports.request(switched, Export.from(body)));
        assertThat(commands.pending(CLOCK.millis())).hasSize(2);
    }

    @Test
    void pendingRetrySupersedesFailureAndDoesNotReviveAfterExpiry() {
        exports.request(VIEWER, Export.from(BODY));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1",
                "status", "rejected", "reason", "unavailable"));
        var body = new Retry("retry");
        assertNotFound(() -> exports.retry(OTHER, "save-1", body));
        exports.retry(VIEWER, "save-1", body);
        exports.retry(VIEWER, "save-1", body);
        assertThat(commands.pending(CLOCK.millis())).hasSize(1);
        assertThat(exports.status(VIEWER, "save-1").body())
                .isEqualTo(Map.of("request_id", "save-1", "state", "REQUESTED"));
        var later = Clock.offset(CLOCK, Duration.ofMinutes(5));
        var restarted = new LiveExports(commands, later, () -> {});
        restarted.retry(VIEWER, "save-1", body);
        assertThat(commands.pending(later.millis())).isEmpty();
        assertThat(restarted.status(VIEWER, "save-1").body())
                .isEqualTo(Map.of("request_id", "save-1", "state", "FAILED",
                        "error", "retry command expired; protected original retained"));
    }

    @Test
    void acceptsOnlyFirstMatchingReceiptAndRecoversArchiveAfterRestart() {
        exports.request(VIEWER, Export.from(BODY));
        var receipt = Map.<String, Object>of("vehicle_id", "v1", "command_id", "save-1",
                "status", "applied", "export", COMPLETED);
        assertThat(commands.report("v2", receipt)).isFalse();
        assertThat(commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1", "status", "applied",
                "export", Map.of("request_id", "other", "state", "COMPLETED")))).isFalse();
        assertThat(commands.report(VEHICLE, receipt)).isTrue();
        assertThat(commands.report(VEHICLE, receipt)).isFalse();
        var restored = new LiveExports(new LiveCommands(new LiveCommandRepository(db), tx, new ObjectMapper()), CLOCK,
                () -> { throw new AssertionError("completed archives need no dispatch"); });
        assertThat(restored.status(VIEWER, "save-1").body()).isEqualTo(COMPLETED);
        assertNotFound(() -> restored.status(OTHER, "save-1"));
    }

    @Test
    void statusRegistersListenerBeforeDispatchAndPersistsCompletion() {
        exports.request(VIEWER, Export.from(BODY));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1", "status", "applied"));
        var online = new LiveExports(commands, CLOCK, () -> {
            var status = commands.pending(CLOCK.millis()).getFirst();
            assertThat(message(status).get("type")).isEqualTo("raw_export_status");
            commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", message(status).get("command_id"),
                    "status", "applied", "export", COMPLETED));
        });
        assertThat(online.status(VIEWER, "save-1").body()).isEqualTo(COMPLETED);
        assertThat(exports.status(VIEWER, "save-1").body()).isEqualTo(COMPLETED);
        assertThat(commands.pending(CLOCK.millis())).isEmpty();
    }

    @Test
    void timedOutStatusKeepsItsCommandAndAcceptsALateCompletion() {
        exports.request(VIEWER, Export.from(BODY));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1", "status", "applied"));
        var waiting = exports.status(VIEWER, "save-1");
        assertThat(waiting.pending()).isTrue();
        assertThat(waiting.body()).isEqualTo(Map.of("request_id", "save-1", "state", "AWAITING_VEHICLE"));
        var status = commands.pending(CLOCK.millis()).getFirst();
        var afterRestart = new LiveExports(new LiveCommands(new LiveCommandRepository(db), tx, new ObjectMapper()), Clock.offset(CLOCK, Duration.ofSeconds(9)),
                () -> { throw new AssertionError("the original poll is still pending"); });
        assertNotFound(() -> afterRestart.status(OTHER, "save-1"));
        assertThat(afterRestart.status(VIEWER, "save-1")).isEqualTo(waiting);
        assertThat(commands.pending(CLOCK.millis() + 9_000)).containsExactly(status);
        assertThat(commands.pending(CLOCK.millis() + 10_000)).isEmpty();
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", message(status).get("command_id"),
                "status", "applied", "export", COMPLETED));
        assertThat(exports.status(VIEWER, "save-1").body()).isEqualTo(COMPLETED);
    }

    @ParameterizedTest
    @ValueSource(strings = {"FAILED", "REJECTED"})
    void lateFailureSurvivesRestartAndIsDeliveredOnce(String state) {
        exports.request(VIEWER, Export.from(BODY));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1", "status", "applied"));
        assertThat(exports.status(VIEWER, "save-1").pending()).isTrue();
        var poll = message(commands.pending(CLOCK.millis()).getFirst());
        var result = Map.of("request_id", "save-1", "state", state);
        assertThat(commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", poll.get("command_id"),
                "status", "applied", "export", result))).isTrue();

        var restored = new LiveCommands(new LiveCommandRepository(db), tx, new ObjectMapper());
        var now = Clock.offset(CLOCK, Duration.ofSeconds(3));
        var afterRestart = new LiveExports(restored, now, () -> {
            var next = message(restored.pending(now.millis()).getFirst());
            restored.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", next.get("command_id"),
                    "status", "applied", "export", COMPLETED));
        });
        assertThat(afterRestart.status(VIEWER, "save-1").body()).isEqualTo(result);
        assertThat(afterRestart.status(VIEWER, "save-1").body()).isEqualTo(COMPLETED);
    }

    @Test
    void acceptedRetryDiscardsOldFailedStatusAndUsesFreshPoll() {
        exports.request(VIEWER, Export.from(BODY));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1", "status", "applied"));
        commands.submit(new ExportAction("raw_export_status", "old", "v1", "save-1",
                CLOCK.millis() + 10_000), CLOCK.millis(), "viewer");
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "old",
                "status", "applied", "export", Map.of("request_id", "save-1", "state", "FAILED")));
        exports.retry(VIEWER, "save-1", new Retry("retry"));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "retry", "status", "applied"));
        var online = new LiveExports(commands, CLOCK, () -> {
            var next = message(commands.pending(CLOCK.millis()).getFirst());
            commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", next.get("command_id"),
                    "status", "applied", "export", COMPLETED));
        });
        assertThat(online.status(VIEWER, "save-1").body()).isEqualTo(COMPLETED);
        assertThat(commands.find("old")).isNull();
    }

    @Test
    void concurrentStatusCallsReserveOnePollAcrossControllers() throws Exception {
        exports.request(VIEWER, Export.from(BODY));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1", "status", "applied"));
        var start = new CyclicBarrier(2);
        var dispatched = new AtomicInteger();
        var first = new LiveExports(commands, CLOCK, dispatched::incrementAndGet);
        var second = new LiveExports(new LiveCommands(new LiveCommandRepository(db), tx, new ObjectMapper()), CLOCK, dispatched::incrementAndGet);
        try (var workers = Executors.newFixedThreadPool(2)) {
            var calls = List.of(first, second).stream().map(service -> workers.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return service.status(VIEWER, "save-1").pending();
            })).toList();
            for (var call : calls) assertThat(call.get(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(dispatched.get()).isEqualTo(1);
        assertThat(commands.pending(CLOCK.millis())).hasSize(1);
    }

    @Test
    void expiredAndAnsweredPollsGiveWayToFreshStatusWithoutLosingTheReceipt() {
        exports.request(VIEWER, Export.from(BODY));
        commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", "save-1", "status", "applied"));
        commands.submit(new ExportAction("raw_export_status", "expired-poll", "v1", "save-1",
                CLOCK.millis() + 10_000), CLOCK.millis(), "viewer");
        var now = Clock.offset(CLOCK, Duration.ofSeconds(10));
        var queued = Map.of("request_id", "save-1", "state", "QUEUED");
        for (var result : List.of(queued, COMPLETED)) {
            var online = new LiveExports(commands, now, () -> {
                var poll = message(commands.pending(now.millis()).getFirst());
                assertThat(poll).containsEntry("type", "raw_export_status");
                commands.report(VEHICLE, Map.of("vehicle_id", "v1", "command_id", poll.get("command_id"),
                        "status", "applied", "export", result));
            });
            assertThat(online.status(VIEWER, "save-1").body()).isEqualTo(result);
            assertThat(db.queryForObject("SELECT count(*) FROM live_commands WHERE kind='raw_export_status'", Integer.class))
                    .isEqualTo(result.equals(COMPLETED) ? 1 : 0);
        }
        assertThat(commands.find("expired-poll")).isNull();
        assertThat(exports.status(VIEWER, "save-1").body()).isEqualTo(COMPLETED);
    }

    @Test
    void commandValidationAndRecoveryUseLatestVersionPerVehicle() {
        var sessions = new LiveSessions(new LiveSessionRepository(db), tx, CLOCK, true, 6_000_000, 2_000_000);
        var view = sessions.start("v1", "CAM_FRONT");
        var active = sessions.command("v1");
        commands.submit(active, CLOCK.millis());
        commands.submit(active, CLOCK.millis());
        assertThat(commands.pending(CLOCK.millis())).hasSize(1);
        assertThat(commands.activeTargets()).containsExactly("v1");
        sessions.stop(view.id());
        commands.submit(sessions.command("v1"), CLOCK.millis());
        assertThat(new LiveCommands(new LiveCommandRepository(db), tx, new ObjectMapper()).activeTargets()).isEmpty();
        assertThatIllegalArgumentException().isThrownBy(() -> new LiveSyncCommand(
                "changed", "v2", active.version(), active.expiresAtMs(), active.channels(),
                active.uplinkBps(), active.streamBps()));
        assertThatIllegalArgumentException().isThrownBy(() -> commands.submit(active, CLOCK.millis() + 30_000));
    }

    private static void assertNotFound(Runnable operation) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(LiveFailure.class,
                error -> assertThat(error.getReason()).isEqualTo(LiveFailure.Reason.NOT_FOUND));
    }
}
