package io.fleetsentinel.api.clip.messaging.producer;

import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.model.ClipOutbox;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** Publish exactly the persisted bytes and wait for a durable Kafka ACK before returning. */
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
public class ClipReferenceProducer {
    private final KafkaTemplate<byte[], byte[]> kafka;

    public void send(ClipOutbox outbox) throws InterruptedException, ExecutionException, TimeoutException {
        var record = new ProducerRecord<>(outbox.getTopic(), outbox.getRecordKey().getBytes(StandardCharsets.UTF_8),
                outbox.getPayload());
        ClipJson.MAPPER.readTree(outbox.getHeaders()).properties().forEach(entry ->
                record.headers().add(entry.getKey(), entry.getValue().asString().getBytes(StandardCharsets.UTF_8)));
        kafka.send(record).get(125, TimeUnit.SECONDS);
    }
}
