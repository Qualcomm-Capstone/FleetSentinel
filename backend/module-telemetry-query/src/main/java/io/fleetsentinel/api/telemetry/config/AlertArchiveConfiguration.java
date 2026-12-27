package io.fleetsentinel.api.telemetry.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerPausingBackOffHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerContainerPauseService;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods = false)
class AlertArchiveConfiguration {
    @Bean
    ConcurrentKafkaListenerContainerFactory<?, ?> alertArchiveListenerFactory(
            ConsumerFactory<Object, Object> consumers,
            KafkaListenerEndpointRegistry registry,
            TaskScheduler scheduler) {
        var factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumers);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        // Keep polling heartbeats during a storage outage, and retain the failed offset.
        var pauses = new ListenerContainerPauseService(registry, scheduler);
        factory.setCommonErrorHandler(new DefaultErrorHandler(null,
                new FixedBackOff(5_000, FixedBackOff.UNLIMITED_ATTEMPTS),
                new ContainerPausingBackOffHandler(pauses)));
        return factory;
    }
}
