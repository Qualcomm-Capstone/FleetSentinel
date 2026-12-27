package io.fleetsentinel.api.live.application;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.api.live.model.LiveSyncCommand;
import io.fleetsentinel.api.live.repository.LiveSessionRepository;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class LiveSessionsIT extends LivePostgresFixture {
    private static final String CAR = "vehicle-1", FRONT = "CAM_FRONT", BACK = "CAM_BACK";
    private final LiveSessionRepository repository = new LiveSessionRepository(db);
    private long now;
    private final Clock clock = new Clock() {
        public Instant instant() { return Instant.ofEpochMilli(now); }
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId zone) { return Clock.fixed(instant(), zone); }
    };
    private LiveSessions sessions;

    @BeforeEach
    void createSessions() {
        now = 1_000_000;
        sessions = new LiveSessions(repository, tx, clock, true, 6_000_000, 2_000_000);
    }


    private static LiveSyncCommand.Channel front(LiveSessions owner) {
        return owner.command(CAR).channels().stream().filter(t -> FRONT.equals(t.camera())).findFirst().orElseThrow();
    }

    private static String negotiate(LiveSessions owner, String sid, String stream) {
        String peer = LiveSessions.token(24);
        owner.negotiate(sid, stream, peer, command -> {});
        return peer;
    }

    private static String tag(String peer) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(peer.getBytes(UTF_8))).substring(0, 24);
    }

    @Test
    void sharesOnePublisherAndRevokesCapabilitiesIndependently() {
        var relay = new LiveSessions(repository, tx, clock, false, 6_000_000, 2_000_000);
        var a = relay.start(CAR, FRONT);
        var b = relay.start(CAR, FRONT);
        String path = a.stream();
        var target = front(relay);
        String token = target.publishToken();
        assertThat(path).isEqualTo(b.stream()).matches("live/vehicle-1/CAM_FRONT/[a-f0-9]{32}");
        assertThat(target.viewers()).isEqualTo(2);
        assertThat(new ObjectMapper().writeValueAsString(target)).doesNotContain("media", "peers");
        assertThat(new ObjectMapper().writeValueAsString(a)).doesNotContain("publish_token", token, "\"peer\"");
        assertThat(relay.authorizeMedia("publish", path, token)).isTrue();
        assertThat(relay.authorizeMedia("publish", path, a.id())).isFalse();
        assertThat(relay.authorizeMedia("read", path, token)).isFalse();
        assertThat(relay.authorizeMedia("read", path, a.id())).isTrue();
        relay.change(a.id(), BACK, false, false, 2L);
        assertThat(relay.authorizeMedia("read", path, a.id())).isFalse();
        assertThat(relay.authorizeMedia("read", path, b.id())).isTrue();
        relay.stop(b.id());
        assertThat(relay.authorizeMedia("publish", path, token)).isFalse();
        assertThat(relay.authorizeMedia("read", path, b.id())).isFalse();
        assertThat(relay.start(CAR, FRONT).stream()).isNotEqualTo(path);
    }

    @Test
    void rejectsInvalidIdentifiersCameraAndMutationVersion() {
        assertThatThrownBy(() -> sessions.start("v/+", FRONT)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> sessions.start(CAR, null)).isInstanceOf(IllegalArgumentException.class);
        String sid = sessions.start(CAR, FRONT).id();
        assertThatThrownBy(() -> sessions.change(sid, BACK, false, false, 9_007_199_254_740_992L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(sessions.get(sid).camera()).isEqualTo(FRONT);
    }

    @Test
    void delayedMutationsCannotUndoCameraSwitchOrResetFirstFrameDeadline() {
        var a = sessions.start(CAR, FRONT);
        String sid = a.id();
        String peer = negotiate(sessions, sid, a.stream());
        sessions.change(sid, null, false, true, 1L);
        now += 10_000;
        var switched = sessions.change(sid, BACK, false, true, 3L);
        assertThat(switched.firstFrameMs()).isNull();
        assertThat(switched.connectUntilMs()).isEqualTo(now + 30_000);
        assertThat(sessions.change(sid, FRONT, true, true, 2L)).isEqualTo(switched);
        assertThat(sessions.ownsExchange(sid, peer)).isFalse();
        assertThatThrownBy(() -> negotiate(sessions, sid, a.stream())).hasMessageContaining("stale");
        now += 15_000;
        sessions.change(sid, null, true, false, null);
        now += 15_000;
        assertThat(sessions.get(sid).ended()).isEqualTo("START_TIMEOUT");
        assertThat(new ObjectMapper().writeValueAsString(sessions.get(sid))).doesNotContain("\"stream\"");
        assertThat(sessions.command(CAR).channels()).isEmpty();
        assertThatThrownBy(() -> sessions.change(sid, null, true, true, null)).hasMessageContaining("ended");
    }

    @Test
    void rejectedRenewalCannotRollBackAnExpiredLeaseOrItsChannelCleanup() {
        String sid = sessions.start(CAR, FRONT).id();
        now += 20_000;
        assertThatThrownBy(() -> sessions.change(sid, null, true, true, 1L)).hasMessageContaining("ended");

        // Read directly so a second sweep cannot mask a rollback of the first one.
        var stored = repository.findViewer(sid).orElseThrow();
        assertThat(stored.ended()).isEqualTo("DISCONNECTED");
        assertThat(stored.generation()).isNull();
        assertThat(stored.mutationVersion()).isZero();
    }

    @Test
    void presenceAndRenewalHaveDifferentDeadlinesForEachViewer() {
        var a = sessions.start(CAR, FRONT);
        var b = sessions.start(CAR, FRONT);
        var lost = sessions.start(CAR, FRONT);
        for (int i = 0; i < 60; i++) {
            sessions.change(a.id(), null, false, true, null);
            sessions.change(b.id(), null, i == 59, true, null);
            now += 10_000;
        }
        assertThat(sessions.get(a.id()).ended()).isEqualTo("EXPIRED");
        assertThat(sessions.get(b.id()).ended()).isNull();
        assertThat(sessions.get(lost.id()).ended()).isEqualTo("DISCONNECTED");
        var target = front(sessions);
        assertThat(target.stream()).isEqualTo(b.stream());
        assertThat(target.viewers()).isOne();
    }

    @Test
    void vehicleWideUplinkKeepsEachOldPeerUntilItsOwnRelayFrame() {
        var a = sessions.start(CAR, FRONT);
        var b = sessions.start(CAR, FRONT);
        String first = negotiate(sessions, a.id(), a.stream());
        String second = negotiate(sessions, b.id(), b.stream());
        var back = sessions.start(CAR, BACK);
        assertThat(sessions.get(a.id()).route()).isEqualTo("peer");
        assertThat(new ObjectMapper().writeValueAsString(sessions.get(a.id()))).doesNotContain(first);
        assertThat(sessions.authorizeMedia("read", a.stream(), a.id())).isFalse();
        assertThat(sessions.start(CAR, FRONT).route()).isEqualTo("mediamtx");
        assertThat(sessions.get(back.id()).route()).isEqualTo("peer");
        assertThat(front(sessions).media()).isTrue();
        assertThat(front(sessions).peers()).hasSize(2);
        assertThat(sessions.switchedToRelay(a.id(), back.stream())).isFalse();
        assertThat(sessions.switchedToRelay(a.id(), a.stream())).isTrue();
        assertThat(sessions.ownsExchange(a.id(), first)).isFalse();
        assertThat(front(sessions).peers()).containsExactly(second);
    }

    @Test
    void congestionRequiresTwoCurrentPeersOnOneCamera() throws Exception {
        var a = sessions.start(CAR, FRONT);
        var b = sessions.start(CAR, BACK);
        var c = sessions.start(CAR, FRONT);
        String first = tag(negotiate(sessions, a.id(), a.stream()));
        String second = tag(negotiate(sessions, b.id(), b.stream()));
        String stale = tag(negotiate(sessions, c.id(), c.stream()));
        String third = tag(negotiate(sessions, c.id(), c.stream()));
        assertThat(sessions.relieveCongestion(CAR, List.of(first, second), null)).isFalse();
        assertThat(sessions.relieveCongestion(CAR, List.of(first, stale), null)).isFalse();
        assertThat(sessions.relieveCongestion(CAR, List.of(first, third), b.stream())).isFalse();
        assertThat(sessions.relieveCongestion(CAR, List.of(first, third), a.stream())).isTrue();
        assertThat(sessions.relieveCongestion(CAR, List.of(first, third), null)).isFalse();
        assertThat(sessions.get(b.id()).route()).isEqualTo("peer");
        assertThat(sessions.get(a.id()).route()).isEqualTo("mediamtx");
    }

    @Test
    void insufficientUplinkRollsBackAdmissionAndBlocksExtraWhipSender() throws Exception {
        var limited = new LiveSessions(repository, tx, clock, true, 200_000, 100_000);
        var a = limited.start(CAR, FRONT);
        var b = limited.start(CAR, FRONT);
        String first = tag(negotiate(limited, a.id(), a.stream()));
        String second = tag(negotiate(limited, b.id(), b.stream()));
        assertThatThrownBy(() -> limited.start(CAR, FRONT)).hasMessageContaining("uplink");
        assertThat(limited.relieveCongestion(CAR, List.of(first, second), null)).isFalse();
        assertThat(front(limited).media()).isFalse();
        assertThat(front(limited).viewers()).isEqualTo(2);
    }

    @Test
    void streamAndMonotonicCommandVersionSurviveRestart() {
        var a = sessions.start(CAR, FRONT);
        a = sessions.change(a.id(), BACK, false, false, 2L);
        assertThat(sessions.command(CAR).version()).isEqualTo(now);
        var second = new LiveSessions(new LiveSessionRepository(db), tx, clock, true, 6_000_000, 2_000_000);
        assertThat(second.get(a.id())).isEqualTo(a);
        assertThat(second.change(a.id(), FRONT, false, false, 1L)).isEqualTo(a);
        var restored = second.command(CAR);
        assertThat(restored.version()).isEqualTo(now + 1);
        assertThat(restored.expiresAtMs()).isEqualTo(now + 30_000);
        var other = second.command("other");
        assertThat(other.version()).isEqualTo(now);
        assertThat(other.channels()).isEmpty();
    }

    @Test
    void freshStateSupersedesTheOldControllerAndSurvivesClockRollback() {
        long initial = sessions.command(CAR).version();
        assertThat(initial).isEqualTo(now);
        now -= 5_000;
        assertThat(sessions.command(CAR).version()).isEqualTo(initial + 1);
    }

    @Test
    void concurrentControllersReserveDistinctVersionsInTheSameDatabase() throws Exception {
        var second = new LiveSessions(new LiveSessionRepository(db), tx, clock, true, 6_000_000, 2_000_000);
        var ready = new CyclicBarrier(2);
        try (var workers = Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 20; i += 2) {
                var firstVersion = workers.submit(() -> nextVersion(sessions, ready));
                var secondVersion = workers.submit(() -> nextVersion(second, ready));
                assertThat(List.of(firstVersion.get(10, TimeUnit.SECONDS), secondVersion.get(10, TimeUnit.SECONDS)))
                        .containsExactlyInAnyOrder(now + i, now + i + 1);
            }
        }
    }

    private long nextVersion(LiveSessions owner, CyclicBarrier ready) throws Exception {
        ready.await(5, TimeUnit.SECONDS);
        return owner.command(CAR).version();
    }
}
