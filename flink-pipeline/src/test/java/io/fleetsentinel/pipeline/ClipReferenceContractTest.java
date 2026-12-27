package io.fleetsentinel.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.pipeline.dedup.DedupFunction;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.transform.DecodeFunction;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ClipReferenceContractTest {
    private static ConsumerRecord<byte[], byte[]> reference(String kind, String boot, long seq) {
        var clip = SegmentRef.newBuilder().setSegmentId(boot).setBlobUri("s3://test/" + boot)
                .setSizeBytes(128).setSampleCount(1).setChecksum("a".repeat(64))
                .setTStart(1000).setTEnd(2000).setState(SegmentRef.State.UPLOADED).build();
        var record = new ConsumerRecord<byte[], byte[]>("telemetry.records", 0, 0,
                "v1".getBytes(StandardCharsets.UTF_8), clip.toByteArray());
        Map.of("vehicle_id", "v1", "boot_id", boot, "seq", Long.toString(seq),
                "kind", kind, "payload_format", "protobuf-v1", "producer_origin", "clip-upload")
                .forEach((key, value) -> record.headers().add(key, value.getBytes(StandardCharsets.UTF_8)));
        return record;
    }

    @Test
    void referenceRetriesDoNotResetOrConsumeSensorSequenceState() throws Exception {
        var clip = reference(Envelope.SEGMENT_KIND, "clip-one", 0);
        var second = reference(Envelope.SEGMENT_KIND, "clip-two", 0);
        var ambiguous = reference(Envelope.SEGMENT_KIND, "clip-three", 0);
        ambiguous.headers().add("producer_origin", null);

        try (var decode = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new DecodeFunction()));
             var dedup = new KeyedOneInputStreamOperatorTestHarness<>(
                     new KeyedProcessOperator<>(new DedupFunction(8)), Decoded::dedupKey, Types.STRING)) {
            decode.open();
            dedup.open();
            var sensor = MqttContractTest.signal(new Envelope("v1", "sensor-boot", 100,
                    Envelope.SIGNAL_KIND, new byte[0], "telemetry.records"), 1000);

            // 발행 주체가 모호한 클립이 일반 기록으로 통과하면 차량의 센서 순번 창이 초기화된다.
            dedup.processElement(new StreamRecord<>(sensor));
            for (var record : List.of(clip, ambiguous, second, clip)) {
                decode.processElement(new StreamRecord<>(DlqSerializationTest.deserialize(record)));
            }
            for (var row : decode.extractOutputValues()) dedup.processElement(new StreamRecord<>(row));
            dedup.processElement(new StreamRecord<>(sensor));

            assertThat(dedup.extractOutputValues()).extracting(Decoded::bootId)
                    .containsExactly("sensor-boot", "clip-one", "clip-two", "clip-one");

            var failures = decode.getSideOutput(PipelineSupport.DLQ);
            assertThat(failures).hasSize(1);
            var wire = DlqSerializationTest.read(failures.peek().getValue());
            assertThat(wire.getPipelineStep()).isEqualTo("envelope");
            assertThat(wire.hasVehicleId()).isFalse();
            assertThat(wire.getOriginalPayload().toByteArray()).isEqualTo(ambiguous.value());
            var origins = wire.getSourceHeadersList().stream()
                    .filter(h -> h.getKey().equals("producer_origin")).toList();
            assertThat(origins).hasSize(2);
            assertThat(origins.get(0).getValue().toStringUtf8()).isEqualTo("clip-upload");
            assertThat(origins.get(1).hasValue()).isFalse();
        }
    }

    @ParameterizedTest
    @CsvSource({"RECORD_KIND_SIGNAL,clip-one,0", "RECORD_KIND_SEGMENT_REF,other,0", "RECORD_KIND_SEGMENT_REF,clip-one,1"})
    void invalidServerReferenceIdentityIsRejected(String kind, String boot, long seq) {
        assertThatThrownBy(() -> Envelope.of(reference(kind, boot, seq))).isInstanceOf(IllegalArgumentException.class);
    }
}
