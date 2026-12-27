package io.fleetsentinel.api.live.config;

import io.fleetsentinel.api.live.application.LiveCommandDispatcher;
import io.fleetsentinel.api.live.application.LiveCommands;
import io.fleetsentinel.api.live.application.LiveControl;
import io.fleetsentinel.api.live.application.LiveExports;
import io.fleetsentinel.api.live.application.LiveSessions;
import io.fleetsentinel.api.live.application.LiveSignalingService;
import io.fleetsentinel.api.live.application.LiveSignals;
import io.fleetsentinel.api.live.application.LiveStreams;
import io.fleetsentinel.api.live.application.MediaSessions;
import io.fleetsentinel.api.live.client.MediaMtxClient;
import io.fleetsentinel.api.live.messaging.LiveMqttConnection;
import io.fleetsentinel.api.live.messaging.consumer.LiveMqttConsumer;
import io.fleetsentinel.api.live.messaging.producer.LiveCommandProducer;
import io.fleetsentinel.api.live.repository.LiveCommandRepository;
import io.fleetsentinel.api.live.repository.LiveSessionRepository;
import io.fleetsentinel.api.live.signaling.IceServers;
import io.fleetsentinel.api.live.signaling.OfferExchange;
import java.nio.file.Path;
import java.time.Clock;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "fleetsentinel.live.enabled", havingValue = "true")
@EnableConfigurationProperties(LiveConfiguration.Settings.class)
class LiveConfiguration {
    private final Clock clock = Clock.systemUTC();
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;

    LiveConfiguration(@Qualifier("postgresDataSource") DataSource db) {
        jdbc = new JdbcTemplate(db);
        transactions = new TransactionTemplate(new JdbcTransactionManager(db));
    }

    @ConfigurationProperties("fleetsentinel.live")
    record Settings(String mqttUri, Path pki, String mediaUrl, String mediaApiUrl,
                    String stunUrl, String turnUrl, String turnSecret, int uplinkBps, int streamBps) {}

    @Bean
    @ConditionalOnProperty(name = "fleetsentinel.live.direct", havingValue = "true")
    IceServers iceServers(Settings settings) {
        return new IceServers(clock, settings.stunUrl(), settings.turnUrl(), settings.turnSecret());
    }

    @Bean
    LiveMqttConnection liveMqttConnection(Settings settings) {
        return new LiveMqttConnection(settings.mqttUri(), settings.pki());
    }

    @Bean
    HealthIndicator liveMqttHealthIndicator(LiveMqttConnection connection) {
        return () -> (connection.ready() ? Health.up() : Health.down()).build();
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    LiveMqttConsumer liveMqttConsumer(LiveMqttConnection connection, LiveControl control, ObjectMapper json) {
        return new LiveMqttConsumer(connection, control, json);
    }

    @Bean(defaultCandidate = false)
    ThreadPoolTaskScheduler liveScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(3);
        scheduler.setThreadNamePrefix("live-");
        return scheduler;
    }

    @Bean
    @DependsOn("postgresMigrations")
    LiveSessions liveSessions(Settings settings, @Nullable OfferExchange exchange) {
        return new LiveSessions(new LiveSessionRepository(jdbc), transactions, clock, exchange != null,
                settings.uplinkBps(), settings.streamBps());
    }

    @Bean
    LiveCommands liveCommands(ObjectMapper json) {
        return new LiveCommands(new LiveCommandRepository(jdbc), transactions, json);
    }

    @Bean
    LiveCommandDispatcher liveCommandDispatcher(LiveSessions sessions, LiveCommands commands, LiveMqttConnection connection) {
        return new LiveCommandDispatcher(clock, sessions, commands, new LiveCommandProducer(connection));
    }

    @Bean
    LiveStreams liveStreams(LiveSessions sessions, Settings settings) {
        return new LiveStreams(sessions, new LiveSignals(), settings.mediaUrl().replaceFirst("/+$", ""));
    }

    @Bean
    MediaSessions mediaSessions(LiveSessions sessions, Settings settings) {
        return new MediaSessions(sessions, new MediaMtxClient(settings.mediaApiUrl()));
    }

    @Bean
    LiveExports liveExports(LiveCommands commands, LiveCommandDispatcher dispatcher) {
        return new LiveExports(commands, clock, dispatcher::dispatch);
    }

    @Bean
    LiveSignalingService liveSignalingService(LiveSessions sessions, LiveCommandDispatcher dispatcher,
                                             @Nullable IceServers ice, @Nullable OfferExchange exchange) {
        return new LiveSignalingService(sessions, dispatcher, ice, exchange);
    }

    @Bean
    LiveControl liveControl(LiveSessions sessions, LiveCommandDispatcher dispatcher, LiveStreams streams,
                            LiveExports exports, @Nullable IceServers ice) {
        return new LiveControl(sessions, dispatcher, streams, exports, ice);
    }
}
