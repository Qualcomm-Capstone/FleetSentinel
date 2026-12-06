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

    private static List<Envelope> collect(EnvelopeDeserializer reader, List<ConsumerRecord<byte[], byte[]>> inputs) {
        var records = new ArrayList<Envelope>();
        var collector = new ListCollector<>(records);
        inputs.forEach(record -> reader.deserialize(record, collector));
        return records;
    }

    private static ConsumerRecord<byte[], byte[]> record(long offset, String kind, String stream) {
        // Deliberately invalid Protobuf. Routing must use only Kafka headers.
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
