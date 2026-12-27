package io.fleetsentinel.api.live.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleetsentinel.api.live.messaging.LiveMqttConnection;
import io.fleetsentinel.api.live.signaling.ExchangeController;
import io.fleetsentinel.api.live.signaling.IceServers;
import io.fleetsentinel.api.live.signaling.OfferExchange;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.LazyInitializationBeanFactoryPostProcessor;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class LiveConfigurationTest {
    // Inspect the signaling beans without opening MQTT or PostgreSQL connections.
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(ctx -> ctx.addBeanFactoryPostProcessor(new LazyInitializationBeanFactoryPostProcessor()))
            .withBean("postgresDataSource", DataSource.class, () -> mock(DataSource.class))
            .withUserConfiguration(LiveConfiguration.class, ExchangeController.class, OfferExchange.class)
            .withPropertyValues("fleetsentinel.live.enabled=true", "fleetsentinel.live.stun-url=",
                    "fleetsentinel.live.turn-url=turn:localhost");

    @Test void relayOnlyDoesNotRequireTurnCredentialsOrExposeSignaling() {
        runner.withPropertyValues("fleetsentinel.live.direct=false", "fleetsentinel.live.turn-secret=")
                .run(ctx -> assertThat(ctx).hasNotFailed().doesNotHaveBean(IceServers.class)
                        .doesNotHaveBean(ExchangeController.class).doesNotHaveBean(OfferExchange.class));
    }

    @Test void directModeRegistersBothSignalingAndIce() {
        runner.withPropertyValues("fleetsentinel.live.direct=true", "fleetsentinel.live.turn-secret=test-secret")
                .run(ctx -> {
                    assertThat(ctx).hasSingleBean(ExchangeController.class).hasSingleBean(OfferExchange.class);
                    assertThat(ctx.getBean(IceServers.class).issue().getFirst()).containsEntry("urls", "turn:localhost");
                });
    }

    @Test void healthTracksMqttSubscription() {
        var connection = mock(LiveMqttConnection.class);
        when(connection.ready()).thenReturn(false, true);
        var indicator = new LiveConfiguration(mock(DataSource.class)).liveMqttHealthIndicator(connection);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
    }
}
