package io.fleetsentinel.api.clip.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaTemplate;

class KafkaProducerConfigTest {
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
            .withUserConfiguration(KafkaProducerConfig.class)
            .withPropertyValues("fleetsentinel.clips.enabled=true");

    @Test
    void usesBootProducerWithApplicationSettings() {
        runner.run(context -> assertThat(context).hasSingleBean(KafkaTemplate.class).hasBean("kafkaTemplate"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"acks=1", "properties.enable.idempotence=false",
            "properties.max.in.flight.requests.per.connection=6", "retries=0",
            "value-serializer=org.apache.kafka.common.serialization.StringSerializer"})
    void refusesUnsafeProducerOverrides(String setting) {
        runner.withPropertyValues("spring.kafka.producer." + setting).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasStackTraceContaining("Clip publishing requires");
        });
    }
}
