package io.fleetsentinel.ingestion;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
final class BatchDelivery {
    private final Set<String> active = ConcurrentHashMap.newKeySet();
    private final Semaphore slots;
    private final KafkaTemplate<byte[], byte[]> kafka;
    private final String topic;
    private final Tracer tracer;
    private final Timer delivery;
    private final Counter records, errors;

    BatchDelivery(KafkaTemplate<byte[], byte[]> kafka, MeterRegistry meters, SdkTracerProvider tracing,
                  @Value("${ingestion.topic}") String topic, @Value("${ingestion.max-inflight}") int limit) {
        this.kafka = kafka;
        this.topic = topic;
        slots = new Semaphore(limit);
        tracer = tracing.get("fleet.ingestion");
        delivery = meters.timer("fleet.bridge.delivery");
        records = meters.counter("fleet.bridge.records");
        errors = meters.counter("fleet.bridge.errors");
        meters.gaugeCollectionSize("fleet.bridge.inflight", java.util.List.of(), active);
    }

    boolean submit(TelemetryBatch batch, Consumer<TelemetryBatch> acknowledge) {
        if (!slots.tryAcquire()) return false;
        if (!active.add(batch.id())) {
            slots.release();
            return false;
        }
        var writes = new CompletableFuture<?>[batch.data().getRecordsCount()];
        for (int i = 0; i < writes.length; i++) {
            var span = tracer.spanBuilder("publish " + topic).setSpanKind(SpanKind.PRODUCER)
                    .setAttribute("messaging.system", "kafka").setAttribute("messaging.destination.name", topic)
                    .startSpan();
            records.increment();
            var sample = Timer.start();
            CompletableFuture<?> write;
            try {
                write = kafka.send(batch.record(topic, batch.data().getRecords(i)));
            } catch (RuntimeException rejected) {
                write = CompletableFuture.failedFuture(rejected);
            }
            writes[i] = write.whenComplete((result, error) -> {
                if (error == null) sample.stop(delivery);
                else {
                    errors.increment();
                    span.setStatus(StatusCode.ERROR);
                }
                span.end();
            });
        }
        // Wait for all results even after a partial failure. The vehicle retries the entire batch.
        CompletableFuture.allOf(writes).whenComplete((ignored, error) -> {
            active.remove(batch.id());
            slots.release();
            if (error == null) acknowledge.accept(batch);
        });
        return true;
    }
}
