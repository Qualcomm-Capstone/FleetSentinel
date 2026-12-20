package io.fleetsentinel.ingestion;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import java.util.ArrayList;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class BatchDeliveryTest {
    // Created by edge.Batch.create with a signal followed by a perception record.
    private static final String WIRE = "RlNNUQMmtSxe5o6wiejzxINN6eXSLYUx6WYjwwQr/J/4rSwqHQoJdmVoaWNsZS0xEgZib290LTEaB2hpc3RvcnkiDggHEOgHGgcSBXNwZWVkIg0ICBDoByIGIgR0ZXN0";
    private static final String TOPIC = "fleet/v1/vehicle-1/up/history";

    @Test void matchesEdgeIdentityAndReceipt() throws Exception {
        byte[] wire = Base64.getDecoder().decode(WIRE);
        var batch = TelemetryBatch.parse(TOPIC, wire);
        assertThat(batch.boot()).isEqualTo("d9e0edc8-446a-5316-8d5c-ba273f6f44f3");
        assertThat(batch.ackTopic()).isEqualTo("fleet/v1/vehicle-1/ack/history");
        assertThat(new String(batch.ack(), UTF_8)).isEqualTo("""
                {"batch_id":"26b52c5ee68eb089e8f3c4834de9e5d22d8531e96623c3042bfc9ff8ad2c2a1d","boot_id":"boot-1","first_seq":7,"last_seq":8,"stream":"history","vehicle_id":"vehicle-1","version":1}""");
        var perception = batch.record("records", batch.data().getRecords(1));
        assertThat(perception.value()).isEqualTo(batch.data().getRecords(1).getPerception().toByteArray());
        assertThat(new String(perception.headers().lastHeader("kind").value(), UTF_8)).isEqualTo("RECORD_KIND_PERCEPTION");
        assertThatThrownBy(() -> TelemetryBatch.parse(TOPIC + "x", wire)).isInstanceOf(IllegalArgumentException.class);
        wire[10] ^= 1;
        assertThatThrownBy(() -> TelemetryBatch.parse(TOPIC, wire)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test @SuppressWarnings("unchecked")
    void waitsForAllWritesAndReleasesSlotAfterFailure() throws Exception {
        var batch = TelemetryBatch.parse(TOPIC, Base64.getDecoder().decode(WIRE));
        KafkaTemplate<byte[], byte[]> kafka = mock(KafkaTemplate.class);
        var a = new CompletableFuture<SendResult<byte[], byte[]>>();
        var b = new CompletableFuture<SendResult<byte[], byte[]>>();
        var last = new CompletableFuture<SendResult<byte[], byte[]>>();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(a, b)
                .thenThrow(new IllegalStateException()).thenReturn(last)
                .thenReturn(CompletableFuture.completedFuture(null));
        try (var traces = SdkTracerProvider.builder().build()) {
            var delivery = new BatchDelivery(kafka, new SimpleMeterRegistry(), traces, "records", 2);
            var acks = new ArrayList<TelemetryBatch>();
            assertThat(delivery.submit(batch, acks::add)).isTrue();
            b.completeExceptionally(new IllegalStateException());
            assertThat(delivery.submit(batch, acks::add)).isFalse();
            a.complete(null);
            assertThat(delivery.submit(batch, acks::add)).isTrue();
            last.complete(null);
            assertThat(acks).isEmpty();
            assertThat(delivery.submit(batch, acks::add)).isTrue();
            assertThat(acks).containsExactly(batch);
        }
    }
}
