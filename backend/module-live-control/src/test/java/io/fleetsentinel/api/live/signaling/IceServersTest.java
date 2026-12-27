package io.fleetsentinel.api.live.signaling;

import static org.assertj.core.api.Assertions.*;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

class IceServersTest {
    @Test void issuesIndependentShortLivedTurnCredentials() {
        var clock = Clock.fixed(Instant.ofEpochSecond(1_000), ZoneOffset.UTC);
        assertThatThrownBy(() -> new IceServers(clock, "", "turn:localhost", ""))
                .isInstanceOf(IllegalArgumentException.class);
        var ice = new IceServers(clock, "stun:test", "turn:test", "temporary-secret");
        var first = ice.issue();
        assertThat(first.getFirst()).containsOnly(entry("urls", "stun:test"));
        assertThat(first.getLast().get("username")).matches("1900:[a-f0-9]{16}");
        assertThat(first.getLast().get("credential")).isNotBlank().isNotEqualTo(ice.issue().getLast().get("credential"));
    }
}
