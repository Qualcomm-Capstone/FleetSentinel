package io.fleetsentinel.api.clip.config;

import java.util.Set;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.stereotype.Component;

/** The outbox marks a clip completed after a durable broker ACK. Reject unsafe overrides at startup. */
@Component
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
final class KafkaProducerConfig implements DefaultKafkaProducerFactoryCustomizer {
    @Override
    public void customize(DefaultKafkaProducerFactory<?, ?> factory) {
        var config = ProducerConfig.configDef().parse(factory.getConfigurationProperties());
        if (!Set.of("all", "-1").contains(config.get(ProducerConfig.ACKS_CONFIG))
                || !Boolean.TRUE.equals(config.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG))
                || (int) config.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION) > 5
                || (int) config.get(ProducerConfig.RETRIES_CONFIG) == 0)
            throw new IllegalStateException("Clip publishing requires acks=all and an idempotent producer");
        if (config.get(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG) != ByteArraySerializer.class
                || config.get(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG) != ByteArraySerializer.class)
            throw new IllegalStateException("Clip publishing requires byte array serializers");
    }
}
