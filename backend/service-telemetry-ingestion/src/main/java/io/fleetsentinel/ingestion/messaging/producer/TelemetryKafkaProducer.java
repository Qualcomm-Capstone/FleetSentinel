package io.fleetsentinel.ingestion.messaging.producer;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fleetsentinel.gateway.proto.MqttTelemetryBatch;
import io.fleetsentinel.gateway.proto.MqttTelemetryRecord;
import io.fleetsentinel.ingestion.config.IngestionProperties;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public final class TelemetryKafkaProducer {
    private final KafkaTemplate<byte[], byte[]> kafka;
    private final String topic;
    private final Tracer tracer;
    private final Timer delivery;
    private final Counter records, errors;

    public TelemetryKafkaProducer(KafkaTemplate<byte[], byte[]> kafka, MeterRegistry meters,
            SdkTracerProvider tracing, IngestionProperties settings) {
        this.kafka = kafka;
        this.topic = settings.topic();
        tracer = tracing.get("fleet.ingestion");
        delivery = meters.timer("fleet.bridge.delivery");
        records = meters.counter("fleet.bridge.records");
        errors = meters.counter("fleet.bridge.errors");
    }

    public CompletableFuture<Void> publish(TelemetryEnvelope batch) {
        var data = batch.data();
        var boot = streamBoot(data);
        var writes = new CompletableFuture<?>[data.getRecordsCount()];
        for (int i = 0; i < writes.length; i++) {
            writes[i] = send(data, boot, data.getRecords(i));
        }
        // Even a partially failed batch must keep its slot until all sends have settled.
        return CompletableFuture.allOf(writes);
    }

    private CompletableFuture<?> send(MqttTelemetryBatch batch, String boot, MqttTelemetryRecord item) {
        var span = tracer.spanBuilder("publish " + topic).setSpanKind(SpanKind.PRODUCER)
                .setAttribute("messaging.system", "kafka").setAttribute("messaging.destination.name", topic)
                .startSpan();
        records.increment();
        var sample = Timer.start();
        CompletableFuture<?> write;
        try {
            write = kafka.send(record(batch, boot, item));
        } catch (RuntimeException rejected) {
            write = CompletableFuture.failedFuture(rejected);
        }
        return write.whenComplete((result, error) -> {
            if (error == null) sample.stop(delivery);
            else {
                errors.increment();
                span.setStatus(StatusCode.ERROR);
            }
            span.end();
        });
    }

    private ProducerRecord<byte[], byte[]> record(MqttTelemetryBatch data, String boot, MqttTelemetryRecord item) {
        byte[] vehicle = data.getVehicleId().getBytes(UTF_8);
        var message = new ProducerRecord<>(topic, vehicle, item.hasSignal()
                ? item.getSignal().toByteArray() : item.getPerception().toByteArray());
        message.headers().add("vehicle_id", vehicle)
                .add("boot_id", boot.getBytes(UTF_8))
                .add("source_boot_id", data.getBootId().getBytes(UTF_8))
                .add("stream_id", data.getStream().getBytes(UTF_8))
                .add("seq", Long.toString(item.getSeq()).getBytes(UTF_8))
                .add("kind", ("RECORD_KIND_" + item.getBodyCase().name()).getBytes(UTF_8))
                .add("report_interval_ms", Integer.toString(item.getReportIntervalMs()).getBytes(UTF_8))
                .add("payload_format", "protobuf-v1".getBytes(UTF_8));
        return message;
    }

    // RFC 9562 UUIDv5 in the URL namespace, identical to the vehicle/boot/stream key.
    private static String streamBoot(MqttTelemetryBatch batch) {
        MessageDigest sha;
        try { sha = MessageDigest.getInstance("SHA-1"); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
        sha.update(HexFormat.of().parseHex("6ba7b8119dad11d180b400c04fd430c8"));
        var name = "fleet:v1:" + batch.getVehicleId() + ":" + batch.getBootId() + ":" + batch.getStream();
        byte[] bytes = sha.digest(name.getBytes(UTF_8));
        bytes[6] = (byte) ((bytes[6] & 0x0f) | 0x50);
        bytes[8] = (byte) ((bytes[8] & 0x3f) | 0x80);
        var buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong()).toString();
    }
}
