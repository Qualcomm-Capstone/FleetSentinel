package io.fleetsentinel.ingestion.application;

import io.fleetsentinel.ingestion.config.IngestionProperties;
import io.fleetsentinel.ingestion.dto.TelemetryAck;
import io.fleetsentinel.ingestion.messaging.MqttConnection;
import io.fleetsentinel.ingestion.messaging.producer.TelemetryAckProducer;
import io.fleetsentinel.ingestion.messaging.producer.TelemetryKafkaProducer;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import org.springframework.stereotype.Service;

/** Admit one copy of each batch and confirm it to the vehicle only after all Kafka writes succeed. */
@Service
public final class TelemetryIngestionService {
    private final Set<String> active = ConcurrentHashMap.newKeySet();
    private final Semaphore slots;
    private final TelemetryKafkaProducer records;
    private final TelemetryAckProducer acknowledgements;
    private final MqttConnection connection;

    public TelemetryIngestionService(TelemetryKafkaProducer records, TelemetryAckProducer acknowledgements,
            MqttConnection connection, IngestionProperties settings, MeterRegistry meters) {
        this.records = records;
        this.acknowledgements = acknowledgements;
        this.connection = connection;
        slots = new Semaphore(settings.maxInflight());
        meters.gaugeCollectionSize("fleet.bridge.inflight", List.of(), active);
    }

    public boolean isReady() {
        return connection.isReady();
    }

    public boolean ingest(TelemetryEnvelope batch) {
        if (!slots.tryAcquire()) return false;
        if (!active.add(batch.id())) {
            slots.release();
            return false;
        }
        CompletableFuture<Void> delivery;
        try {
            delivery = records.publish(batch);
        } catch (RuntimeException rejected) {
            release(batch.id());
            return false;
        }
        delivery.whenComplete((ignored, error) -> {
            release(batch.id());
            if (error == null) acknowledgements.publish(TelemetryAck.from(batch));
        });
        return true;
    }

    private void release(String batchId) {
        active.remove(batchId);
        slots.release();
    }
}
