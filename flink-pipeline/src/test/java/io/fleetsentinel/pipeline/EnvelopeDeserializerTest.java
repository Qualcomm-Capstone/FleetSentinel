package io.fleetsentinel.pipeline;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.pipeline.model.Envelope;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class EnvelopeDeserializerTest {
    @Test
    void onlyLiveSignalsReachAlertDecoderWhileStorageReceivesEveryRecord() {
        var inputs = List.of(
                record(0, "SIGNAL", "status"),
                record(1, "PERCEPTION", "status"),
                record(2, "SIGNAL", "history"),
                record(3, "SIGNAL", "event"),
                record(4, "SEGMENT_REF", null),
                record(5, "SIGNAL", null));
        var alerts = collect(EnvelopeDeserializer.forAlerts(), inputs);
        assertThat(alerts).extracting(Envelope::sourceOffset).containsExactly(0L, 3L, 5L);
        assertThat(alerts).extracting(Envelope::streamId).containsExactly("status", "event", "legacy");

        var storage = collect(new EnvelopeDeserializer(), inputs);
        assertThat(storage).extracting(Envelope::sourceOffset).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        assertThat(storage).allMatch(e -> e.validationError() == null);
    }

    @Test
    void usesLastHeaderLikeEnvelopeAndLeavesInvalidRecordsForStorageDlq() {
        var history = record(0, "SIGNAL", "event");
        history.headers().add("stream_id", "history".getBytes(UTF_8));
        var missingKind = record(1, "SIGNAL", "status");
        missingKind.headers().remove("kind");
        var unknownStream = record(2, "SIGNAL", "unknown");
        var inputs = List.of(history, missingKind, unknownStream);
        assertThat(collect(EnvelopeDeserializer.forAlerts(), inputs)).isEmpty();
        var storage = collect(new EnvelopeDeserializer(), inputs);
        assertThat(storage.get(0).streamId()).isEqualTo("history");
        assertThat(storage.subList(1, 3)).allSatisfy(e -> {
            assertThat(e.validationError()).isNotNull();
            assertThat(e.payload()).containsExactly(0x0a, 0x7f);
        });
    }

    @Test
    void missingFormatIsLeftForDecodeButAmbiguousHeadersAreRejectedAtSource() {
        var missing = record(0, "SIGNAL", "status");
        missing.headers().remove("payload_format");
        var duplicate = record(1, "SIGNAL", "status");
        duplicate.headers().add("payload_format", "protobuf-v1".getBytes(UTF_8));
        var nullValue = record(2, "SIGNAL", "status");
        nullValue.headers().remove("payload_format").add("payload_format", null);

        var storage = collect(new EnvelopeDeserializer(), List.of(missing, duplicate, nullValue));
        assertThat(storage.get(0).validationError()).isNull();
        assertThat(storage.get(0).protobufTelemetry()).isFalse();
        assertThat(storage.subList(1, 3)).allSatisfy(envelope -> {
            assertThat(envelope.validationError()).isEqualTo("ambiguous payload format");
            assertThat(envelope.vehicleId()).isNull();
        });
    }

    @Test
    void onlyAnAbsentOriginCanBeTreatedAsAnOrdinaryRecord() {
        var ordinary = record(0, "SEGMENT_REF", null);
        var nullOrigin = record(1, "SEGMENT_REF", null);
        nullOrigin.headers().add("producer_origin", null);
        var duplicate = record(0, "SEGMENT_REF", null);
        duplicate.headers().remove("boot_id").add("boot_id", "clip-one".getBytes(UTF_8));
        duplicate.headers().add("producer_origin", "clip-upload".getBytes(UTF_8))
                .add("producer_origin", "clip-upload".getBytes(UTF_8));

        var storage = collect(new EnvelopeDeserializer(), List.of(ordinary, nullOrigin, duplicate));
        assertThat(storage.get(0).validationError()).isNull();
        assertThat(storage.get(0).serverClipReference()).isFalse();
        assertThat(storage.subList(1, 3)).allSatisfy(envelope -> {
            assertThat(envelope.validationError()).isEqualTo("ambiguous producer origin");
            assertThat(envelope.vehicleId()).isNull();
        });
    }

    private static List<Envelope> collect(EnvelopeDeserializer reader, List<ConsumerRecord<byte[], byte[]>> inputs) {
        var records = new ArrayList<Envelope>();
        var collector = new ListCollector<>(records);
        inputs.forEach(record -> reader.deserialize(record, collector));
        return records;
    }

    private static ConsumerRecord<byte[], byte[]> record(long offset, String kind, String stream) {
        // 잘못된 Protobuf를 넣어도 Kafka 헤더만으로 경보 입력을 선별할 수 있어야 한다.
        var record = new ConsumerRecord<>("telemetry.records", 0, offset, "v1".getBytes(UTF_8),
                new byte[]{0x0a, 0x7f});
        var headers = record.headers();
        headers.add("vehicle_id", record.key());
        headers.add("boot_id", "boot".getBytes(UTF_8));
        headers.add("seq", Long.toString(offset).getBytes(UTF_8));
        headers.add("kind", ("RECORD_KIND_" + kind).getBytes(UTF_8));
        headers.add("payload_format", "protobuf-v1".getBytes(UTF_8));
        if (stream != null) {
            headers.add("stream_id", stream.getBytes(UTF_8));
            headers.add("source_boot_id", "boot".getBytes(UTF_8));
            headers.add("report_interval_ms", "500".getBytes(UTF_8));
        }
        return record;
    }
}
