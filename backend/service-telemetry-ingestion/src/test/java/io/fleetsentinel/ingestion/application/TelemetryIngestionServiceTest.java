package io.fleetsentinel.ingestion.application;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

import io.fleetsentinel.ingestion.config.IngestionProperties;
import io.fleetsentinel.ingestion.dto.TelemetryAck;
import io.fleetsentinel.ingestion.messaging.MqttConnection;
import io.fleetsentinel.ingestion.messaging.producer.TelemetryAckProducer;
import io.fleetsentinel.ingestion.messaging.producer.TelemetryKafkaProducer;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import java.nio.file.Path;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

@SuppressWarnings("unchecked")
class TelemetryIngestionServiceTest {
    // Created by edge.Batch.create with a signal followed by a perception record.
    private static final String WIRE = "RlNNUQMmtSxe5o6wiejzxINN6eXSLYUx6WYjwwQr/J/4rSwqHQoJdmVoaWNsZS0xEgZib290LTEaB2hpc3RvcnkiDggHEOgHGgcSBXNwZWVkIg0ICBDoByIGIgR0ZXN0";
    private static final String TOPIC = "fleet/v1/vehicle-1/up/history";
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final SdkTracerProvider traces = SdkTracerProvider.builder().build();
    private final KafkaTemplate<byte[], byte[]> kafka = mock(KafkaTemplate.class);
    private final TelemetryAckProducer acknowledgements = mock(TelemetryAckProducer.class);
    private final IngestionProperties settings = new IngestionProperties("ssl://localhost:8883", Path.of("."), "records", 2);
    private final TelemetryIngestionService service = new TelemetryIngestionService(
            new TelemetryKafkaProducer(kafka, meters, traces, settings),
            acknowledgements, mock(MqttConnection.class), settings, meters);

    @AfterEach void close() {
        traces.close();
        meters.close();
    }

    @Test void matchesEdgeIdentityAndReceipt() throws Exception {
        byte[] wire = Base64.getDecoder().decode(WIRE);
        var batch = TelemetryEnvelope.parse(TOPIC, wire);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        assertThat(service.ingest(batch)).isTrue();
        ArgumentCaptor<ProducerRecord<byte[], byte[]>> sent = ArgumentCaptor.captor();
        verify(kafka, times(2)).send(sent.capture());
        var perception = sent.getValue();
        assertThat(perception.topic()).isEqualTo("records");
        assertThat(perception.key()).isEqualTo("vehicle-1".getBytes(UTF_8));
        assertThat(perception.value()).isEqualTo(batch.data().getRecords(1).getPerception().toByteArray());
        assertThat(new String(perception.headers().lastHeader("kind").value(), UTF_8)).isEqualTo("RECORD_KIND_PERCEPTION");
        assertThat(new String(perception.headers().lastHeader("boot_id").value(), UTF_8))
                .isEqualTo("d9e0edc8-446a-5316-8d5c-ba273f6f44f3");
        verify(acknowledgements).publish(new TelemetryAck(
                "26b52c5ee68eb089e8f3c4834de9e5d22d8531e96623c3042bfc9ff8ad2c2a1d",
                "boot-1", 7, 8, "history", "vehicle-1", 1));
        assertThatThrownBy(() -> TelemetryEnvelope.parse(TOPIC + "x", wire)).isInstanceOf(IllegalArgumentException.class);
        wire[10] ^= 1;
        assertThatThrownBy(() -> TelemetryEnvelope.parse(TOPIC, wire)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void waitsForAllWritesAndReleasesSlotAfterFailure() throws Exception {
        var batch = TelemetryEnvelope.parse(TOPIC, Base64.getDecoder().decode(WIRE));
        var a = new CompletableFuture<SendResult<byte[], byte[]>>();
        var b = new CompletableFuture<SendResult<byte[], byte[]>>();
        var last = new CompletableFuture<SendResult<byte[], byte[]>>();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(a, b)
                .thenThrow(new IllegalStateException()).thenReturn(last)
                .thenReturn(CompletableFuture.completedFuture(null));
        assertThat(service.ingest(batch)).isTrue();
        b.completeExceptionally(new IllegalStateException());
        assertThat(service.ingest(batch)).isFalse();
        a.complete(null);
        assertThat(service.ingest(batch)).isTrue();
        last.complete(null);
        verifyNoInteractions(acknowledgements);
        assertThat(service.ingest(batch)).isTrue();
        verify(acknowledgements).publish(TelemetryAck.from(batch));
        assertThat(meters.get("fleet.bridge.errors").counter().count()).isEqualTo(2);
        assertThat(meters.get("fleet.bridge.delivery").timer().count()).isEqualTo(4);
        assertThat(meters.get("fleet.bridge.inflight").gauge().value()).isZero();
    }

    @Test void boundsConcurrentBatchesAndOnlyAcknowledgesAfterTheLastWrite() throws Exception {
        var first = TelemetryEnvelope.parse(TOPIC, Base64.getDecoder().decode(WIRE));
        var second = new TelemetryEnvelope("second", first.data());
        var third = new TelemetryEnvelope("third", first.data());
        var pending = new CompletableFuture<SendResult<byte[], byte[]>>();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null), pending);
        assertThat(service.ingest(first)).isTrue();
        assertThat(service.ingest(first)).isFalse();
        assertThat(service.ingest(second)).isTrue();
        assertThat(service.ingest(third)).isFalse();
        assertThat(meters.get("fleet.bridge.inflight").gauge().value()).isEqualTo(2);
        verifyNoInteractions(acknowledgements);
        pending.complete(null);
        verify(acknowledgements).publish(TelemetryAck.from(first));
        verify(acknowledgements).publish(TelemetryAck.from(second));
        assertThat(service.ingest(third)).isTrue();
    }
}
