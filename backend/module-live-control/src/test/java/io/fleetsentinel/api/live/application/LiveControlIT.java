package io.fleetsentinel.api.live.application;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;

import io.fleetsentinel.api.live.dto.LiveRequests.Change;
import io.fleetsentinel.api.live.dto.LiveRequests.Export;
import io.fleetsentinel.api.live.dto.LiveRequests.Retry;
import io.fleetsentinel.api.live.messaging.producer.LiveCommandProducer;
import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.api.live.model.LiveSyncCommand;
import io.fleetsentinel.api.live.model.PendingCommand;
import io.fleetsentinel.api.live.repository.LiveCommandRepository;
import io.fleetsentinel.api.live.repository.LiveSessionRepository;
import io.fleetsentinel.api.live.signaling.IceServers;
import io.fleetsentinel.api.live.signaling.OfferExchange;
import io.fleetsentinel.api.live.web.LiveController;
import io.fleetsentinel.gateway.proto.MqttTelemetryBatch;
import io.fleetsentinel.gateway.proto.MqttTelemetryRecord;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.ObjectMapper;

class LiveControlIT extends LivePostgresFixture {
    private final ObjectMapper json = new ObjectMapper();
    private LiveCommands commands;
    private LiveCommandProducer mqtt;
    private LiveSessions sessions;
    private IceServers ice;
    private Clock clock;
    private LiveControl control;
    private LiveStreams streams;
    private LiveCommandDispatcher dispatcher;
    private LiveSignalingService signaling;
    private OfferExchange exchange;

    @BeforeEach
    void createControl() {
        commands = spy(new LiveCommands(new LiveCommandRepository(db), tx, json));
        mqtt = mock(LiveCommandProducer.class);
        clock = mock(Clock.class);
        when(clock.millis()).thenReturn(1_000_000L);
        sessions = spy(new LiveSessions(new LiveSessionRepository(db), tx, clock, true, 6_000_000, 2_000_000));
        ice = spy(new IceServers(clock, "", "", ""));
        dispatcher = new LiveCommandDispatcher(clock, sessions, commands, mqtt);
        streams = new LiveStreams(sessions, new LiveSignals(), "http://localhost:8889");
        exchange = new OfferExchange();
        signaling = new LiveSignalingService(sessions, dispatcher, ice, exchange);
        control = new LiveControl(sessions, dispatcher, streams, new LiveExports(commands, clock, dispatcher::dispatch), ice);
    }

    @AfterEach void close() {
        if (streams != null) streams.close();
    }

    @Test void refreshSkipsHistoricalVehicles() {
        db.update("""
                INSERT INTO live_viewers(id,vehicle,camera,started_ms,expires_ms,present_until_ms,connect_until_ms,ended)
                SELECT 's'||n,'v'||n,'CAM_FRONT',0,1,1,1,'STOPPED' FROM generate_series(1,100) n
                """);
        dispatcher.refresh();
        verify(sessions, never()).shared(anyString(), anyString());
        verify(sessions, never()).command(anyString());
        assertThat(sessions.activeVehicles()).isEmpty();
    }

    @Test void exportsDoNotBuildTheViewerScreenOrIssueIceCredentials() {
        var id = control.open("v1", "CAM_FRONT").session().id();
        clearInvocations(sessions, ice);
        control.requestExport(id, new Export("save", 10, 20, "video", null, null));
        control.exportStatus(id, "save");
        control.retryExport(id, "save", new Retry("retry"));
        verifyNoInteractions(ice);
        verify(sessions, never()).shared(anyString(), anyString());
    }

    private void sample(int speed) {
        var signal = VehicleSignal.newBuilder().setChannel("ego_pose").setSensorTime(speed + 1)
                .putValuesNum("speed_mps", speed);
        var batch = MqttTelemetryBatch.newBuilder().setVehicleId("v1").setStream("status")
                .addRecords(MqttTelemetryRecord.newBuilder().setSignal(signal)).build();
        control.observe(new TelemetryEnvelope("test", batch));
    }

    @Test void samplesUseTheCurrentLeaseAndStopImmediatelyOnRevocation() throws Exception {
        var sid = control.open("v1", "CAM_FRONT").session().id();
        var mvc = MockMvcBuilders.standaloneSetup(new LiveController(control, signaling, mock(MediaSessions.class))).build();
        var stream = mvc.perform(get("/api/live/views/{sid}/signals/stream", sid))
                .andExpect(request().asyncStarted()).andReturn();
        dispatcher.refresh();
        for (int i = 0; i < 10; i++) sample(i);
        await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(stream.getResponse().getContentAsString()).contains("\"value\":9"));
        verify(sessions, times(1)).get(sid);
        control.stop(sid);
        assertThat(stream.getAsyncResult(3000)).isNull();
    }

    @Test void expiredLeaseRejectsTheNextSampleEvenWithoutPeriodicRefresh() throws Exception {
        var sid = control.open("v1", "CAM_FRONT").session().id();
        var mvc = MockMvcBuilders.standaloneSetup(new LiveController(control, signaling, mock(MediaSessions.class))).build();
        var stream = mvc.perform(get("/api/live/views/{sid}/signals/stream", sid))
                .andExpect(request().asyncStarted()).andReturn();
        when(clock.millis()).thenReturn(1_020_001L);
        sample(123);
        assertThat(stream.getAsyncResult(3000)).isNull();
        assertThat(stream.getResponse().getContentAsString()).doesNotContain("\"value\":123");
    }

    private String peer(String id) {
        return db.queryForObject("SELECT peer FROM live_viewers WHERE id=?", String.class, id);
    }

    @Test void busyExchangeKeepsPreviousPeerInDatabaseAndNextSnapshot() {
        var view = control.open("v1", "CAM_FRONT").session();
        signaling.offer(view.id(), view.stream(), "v=0").complete("v=0");
        var original = peer(view.id());
        for (int i = 0; i < 256; i++) exchange.register("peer" + i, Map.of(), () -> true);

        assertThatThrownBy(() -> signaling.offer(view.id(), view.stream(), "v=0"))
                .isInstanceOfSatisfying(LiveFailure.class, e -> assertThat(e.getReason()).isEqualTo(LiveFailure.Reason.EXCHANGE_BUSY));
        dispatcher.refresh();
        assertThat(peer(view.id())).isEqualTo(original);
        assertThat(commands.pending(clock.millis()).getFirst().payload()).contains(original);
    }

    @Test void failedOutboxWritePreservesPreviousPeerAndReleasesTheReservation() {
        var view = control.open("v1", "CAM_FRONT").session();
        signaling.offer(view.id(), view.stream(), "v=0").complete("v=0");
        String original = peer(view.id());
        for (int i = 0; i < 255; i++) exchange.register("peer" + i, Map.of(), () -> true);
        doAnswer(call -> {
            call.callRealMethod();
            throw new IllegalStateException("outbox failed");
        }).doCallRealMethod().when(commands).submit(any(LiveSyncCommand.class), anyLong());
        assertThatThrownBy(() -> signaling.offer(view.id(), view.stream(), "v=0")).hasMessage("outbox failed");
        assertThat(peer(view.id())).isEqualTo(original);
        assertThat(commands.pending(clock.millis()).getFirst().payload()).contains(original);
        assertThat(signaling.offer(view.id(), view.stream(), "v=0").cancel(false)).isTrue();
    }

    @Test void cancellingOnlyClearsTheMatchingPeerAndUpdatesTheDurableSnapshot() {
        var view = control.open("v1", "CAM_FRONT").session();
        var first = signaling.offer(view.id(), view.stream(), "v=0");
        var second = signaling.offer(view.id(), view.stream(), "v=0");
        var current = peer(view.id());
        first.cancel(false);
        assertThat(peer(view.id())).isEqualTo(current);
        second.cancel(false);
        assertThat(peer(view.id())).isNull();
        assertThat(commands.pending(clock.millis()).getFirst().payload()).doesNotContain(current);
    }

    @Test void aBusyVehicleDoesNotBlockOtherVehicles() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(call -> {
            entered.countDown();
            release.await(10, TimeUnit.SECONDS);
            return call.callRealMethod();
        }).when(sessions).command("v1");
        try (var workers = Executors.newFixedThreadPool(2)) {
            var first = workers.submit(() -> control.open("v1", "CAM_FRONT"));
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                var second = workers.submit(() -> control.open("v2", "CAM_FRONT"));
                assertThat(second.get(3, TimeUnit.SECONDS).session().vehicle()).isEqualTo("v2");
            } finally {
                release.countDown();
            }
            assertThat(first.get(3, TimeUnit.SECONDS).session().vehicle()).isEqualTo("v1");
        }
    }

    @Test void brokerBackpressureDoesNotStarveLaterCommands() {
        control.open("v1", "CAM_FRONT");
        control.open("v2", "CAM_FRONT");
        control.open("v3", "CAM_FRONT");
        var delivered = new ArrayList<String>();
        when(mqtt.ready()).thenReturn(true);
        for (int i = 0; i < 4; i++) {
            when(mqtt.publish(any())).thenAnswer(call -> delivered.add(call.<PendingCommand>getArgument(0).vehicle()))
                    .thenReturn(false);
            dispatcher.dispatch();
        }
        assertThat(delivered).containsExactly("v1", "v2", "v3", "v1");
    }

    @Test void failingFirstCommandDoesNotBlockAnotherVehicle() {
        control.open("v1", "CAM_FRONT");
        control.open("v2", "CAM_FRONT");
        when(mqtt.ready()).thenReturn(true);
        when(mqtt.publish(any())).thenAnswer(call -> "v2".equals(call.<PendingCommand>getArgument(0).vehicle()));
        dispatcher.dispatch();
        dispatcher.dispatch();
        verify(mqtt).publish(argThat(command -> command.vehicle().equals("v2")));
        assertThat(commands.pending(clock.millis())).hasSize(2);
    }

    @Test void onlyTheCurrentCameraCanConfirmFirstFrame() {
        var first = control.open("v1", "CAM_FRONT");
        String id = first.session().id();
        var next = control.change(id, new Change("CAM_BACK", false, 2L, false, null, null));
        assertThat(control.change(id, new Change(null, false, null, true, first.session().stream(), "peer"))
                .session().firstFrameMs()).isNull();
        assertThat(control.change(id, new Change(null, false, null, true, next.session().stream(), "peer"))
                .session().firstFrameMs()).isEqualTo(clock.millis());
    }

    @Test void refreshPublishesOneStopAfterPresenceExpiresEvenIfMqttWasOffline() {
        var view = control.open("v1", "CAM_FRONT");
        when(clock.millis()).thenReturn(1_020_001L);
        dispatcher.refresh();
        assertThat(control.view(view.session().id()).session().ended()).isEqualTo("DISCONNECTED");
        var pending = commands.pending(clock.millis());
        assertThat(pending).hasSize(1);
        assertThat(message(pending.getFirst())).containsEntry("channels", List.of());
        when(mqtt.ready()).thenReturn(true);
        dispatcher.refresh();
        assertThat(commands.pending(clock.millis())).isEqualTo(pending);
        verify(mqtt).publish(pending.getFirst());
    }

    @Test void exportReceiptCannotReplaceLiveHealth() {
        var view = control.open("v1", "CAM_FRONT");
        var sync = message(commands.pending(clock.millis()).getFirst());
        var health = Map.of("source_ended", true);
        control.report("v1", false, Map.of("command_id", sync.get("command_id"),
                "vehicle_id", "v1", "status", "applied", "live", health));
        control.requestExport(view.session().id(), new Export("save", 10, 20, "video", null, null));
        control.report("v1", false, Map.of("command_id", "save",
                "vehicle_id", "v1", "status", "applied", "export", Map.of("state", "QUEUED")));
        assertThat(control.view(view.session().id()).edge()).isEqualTo(health);
    }

    @Test void onlyFreshCongestionForTheCurrentVehicleAndStreamTriggersHandover() throws Exception {
        var a = control.open("v1", "CAM_FRONT");
        var b = control.open("v1", "CAM_FRONT");
        String stream = a.session().stream();
        String id = a.session().id();
        assertThat(control.view(id).sharedCamera()).isTrue();
        signaling.offer(id, stream, "v=0");
        signaling.offer(b.session().id(), stream, "v=0");
        var command = message(commands.pending(clock.millis()).getFirst());
        var tags = new java.util.ArrayList<String>();
        for (var peer : json.valueToTree(command).path("channels").get(0).path("peers")) {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(peer.asString().getBytes(UTF_8));
            tags.add(HexFormat.of().formatHex(hash, 0, 12));
        }
        var alert = congestion(command, stream, tags);
        control.report("v2", true, alert);
        control.report("v1", true, congestion(command, "other", tags));
        when(clock.millis()).thenReturn(1_005_001L);
        control.report("v1", true, alert);
        dispatcher.refresh();
        control.report("v1", true, alert);
        assertThat(control.view(id).session().route()).isEqualTo("peer");
        var latest = message(commands.pending(clock.millis()).getFirst());
        control.report("v1", true, congestion(latest, stream, tags));
        var relayed = control.view(id);
        assertThat(relayed.session().route()).isEqualTo("mediamtx");
        assertThat(relayed.whepUrl()).isEqualTo("http://localhost:8889/" + stream + "/whep");
    }

    private Map<String, Object> congestion(Map<String, Object> sync, String stream, List<String> tags) {
        return Map.of("command_id", sync.get("command_id"),
                "stream", stream, "congested_peers", tags);
    }
}
