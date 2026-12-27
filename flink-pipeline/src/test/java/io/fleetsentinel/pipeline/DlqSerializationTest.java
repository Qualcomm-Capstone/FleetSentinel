package io.fleetsentinel.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.gateway.proto.DlqEnvelope;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.dedup.DedupFunction;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.DlqRecord;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.transform.DecodeFunction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class DlqSerializationTest {
    static ConsumerRecord<byte[], byte[]> input(byte[] payload) {
        var record = new ConsumerRecord<byte[], byte[]>("telemetry.records", 3, 42,
                "v1".getBytes(StandardCharsets.UTF_8), payload);
        Map.of("vehicle_id", "v1", "boot_id", "storage-boot", "source_boot_id", "vehicle-boot",
                "seq", "7", "stream_id", "event", "report_interval_ms", "1000",
                "kind", "RECORD_KIND_SIGNAL", "payload_format", "protobuf-v1").forEach((k, v) -> record.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
        record.headers().add("binary", new byte[]{0, -1, 5});
        record.headers().add("binary", null);
        return record;
    }

    static Envelope deserialize(ConsumerRecord<byte[], byte[]> input) {
        var envelopes = new ArrayList<Envelope>();
        new EnvelopeDeserializer().deserialize(input, new ListCollector<>(envelopes));
        assertThat(envelopes).hasSize(1);
        return envelopes.get(0);
    }

    static DlqEnvelope read(DlqRecord failure) throws Exception {
        return DlqEnvelope.parseFrom(new DlqSerializationSchema().serialize(failure));
    }

    @Test void malformedProtobufReachesDlqWithReplayIdentityAndOriginalBytes() throws Exception {
        byte[] payload = {(byte) 0xff};
        var input = input(payload);
        try (var h = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new DecodeFunction()))) {
            h.open();
            h.processElement(new StreamRecord<>(Envelope.of(input)));
            assertThat(h.extractOutputValues()).isEmpty();
            var failures = h.getSideOutput(PipelineSupport.DLQ);
            assertThat(failures).hasSize(1);
            var failure = failures.peek().getValue();
            var wire = read(failure);
            assertThat(wire.getFormatVersion()).isEqualTo(3);
            assertThat(wire.getAttempt()).isEqualTo(1);
            assertThat(wire.getOriginalPayload().toByteArray()).isEqualTo(payload);
            assertThat(wire.getSourceKey().toByteArray()).isEqualTo(input.key());
            assertThat(wire.getSourcePartition()).isEqualTo(3);
            assertThat(wire.getSourceOffset()).isEqualTo(42L);
            assertThat(wire.getSourceSubscription()).isEqualTo("telemetry.records");
            assertThat(wire.getVehicleId()).isEqualTo("v1");
            assertThat(wire.getBootId()).isEqualTo("storage-boot");
            assertThat(wire.getSourceBootId()).isEqualTo("vehicle-boot");
            assertThat(wire.getStreamId()).isEqualTo("event");
            assertThat(wire.getSeq()).isEqualTo(7L);
            assertThat(wire.getReportIntervalMs()).isEqualTo(1000L);
            assertThat(wire.getKind()).isEqualTo("RECORD_KIND_SIGNAL");
            assertThat(wire.getErrorClass().name()).isEqualTo("PARSE_FAILURE");
            assertThat(wire.getProcessingTime()).isEqualTo(failure.processingTime() * 1000);

            var headers = wire.getSourceHeadersList();
            assertThat(headers).hasSize(input.headers().toArray().length);
            for (int i = 0; i < headers.size(); i++) {
                var header = headers.get(i);
                var original = input.headers().toArray()[i];
                assertThat(header.getKey()).isEqualTo(original.key());
                assertThat(header.hasValue()).isEqualTo(original.value() != null);
                if (header.hasValue()) assertThat(header.getValue().toByteArray()).isEqualTo(original.value());
            }
        }
    }

    @Test void invalidHeadersPreserveKafkaSourceInDlq() throws Exception {
        var input = input(null);
        input.headers().remove("source_boot_id");
        input.headers().add("seq", null);
        try (var decode = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new DecodeFunction()))) {
            decode.open();
            decode.processElement(new StreamRecord<>(deserialize(input)));
            assertThat(decode.extractOutputValues()).isEmpty();
            var failures = decode.getSideOutput(PipelineSupport.DLQ);
            assertThat(failures).hasSize(1);
            var wire = read(failures.peek().getValue());
            assertThat(wire.hasOriginalPayload()).isFalse();
            assertThat(wire.getSourceOffset()).isEqualTo(42L);
            assertThat(wire.getPipelineStep()).isEqualTo("envelope");
            assertThat(wire.hasVehicleId()).isFalse();
            assertThat(wire.hasSeq()).isFalse();
            assertThat(wire.getSourceHeadersList()).hasSize(input.headers().toArray().length);
        }
    }

    @Test
    void missingKindAndFormatAreReportedAtTheRoutingStep() throws Exception {
        var input = input(new byte[]{1});
        input.headers().remove("kind").remove("payload_format");
        try (var decode = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new DecodeFunction()))) {
            decode.open();
            decode.processElement(new StreamRecord<>(Envelope.of(input)));
            assertThat(decode.extractOutputValues()).isEmpty();
            assertThat(decode.getSideOutput(PipelineSupport.DLQ)).singleElement().satisfies(record -> {
                assertThat(record.getValue().errorClass()).isEqualTo(DlqRecord.ErrorClass.SCHEMA_VALIDATION_FAILURE);
                assertThat(record.getValue().pipelineStep()).isEqualTo("route");
            });
        }
    }

    @Test void rejectedFormatsAndMalformedBytesDoNotConsumeTheCorrectedSequence() throws Exception {
        byte[] valid = VehicleSignal.newBuilder().setSceneId("scene").setChannel("speed")
                .setSensorTime(1000).setLogTime(1000).putValuesNum("speed_mps", 1).build().toByteArray();
        var untagged = input(valid);
        untagged.headers().remove("payload_format");
        try (var decode = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new DecodeFunction()));
             var dedup = new KeyedOneInputStreamOperatorTestHarness<>(
                     new KeyedProcessOperator<>(new DedupFunction(8)), Decoded::dedupKey, Types.STRING)) {
            decode.open();
            dedup.open();
            for (var kafkaRecord : List.of(untagged, input(new byte[]{(byte) 0xff}), input(new byte[0]), input(valid), input(valid))) {
                decode.processElement(new StreamRecord<>(Envelope.of(kafkaRecord)));
            }
            for (var record : decode.extractOutputValues()) dedup.processElement(new StreamRecord<>(record));
            assertThat(decode.getSideOutput(PipelineSupport.DLQ)).extracting(row -> row.getValue().errorClass())
                    .containsExactly(DlqRecord.ErrorClass.SCHEMA_VALIDATION_FAILURE, DlqRecord.ErrorClass.PARSE_FAILURE,
                            DlqRecord.ErrorClass.SCHEMA_VALIDATION_FAILURE);
            assertThat(decode.getSideOutput(PipelineSupport.DLQ)).extracting(row -> row.getValue().pipelineStep())
                    .containsExactly("format", "decode", "validate-signal");
            assertThat(dedup.extractOutputValues()).extracting(Decoded::seq).containsExactly(7L);
        }
    }

    @Test void legacyEnvelopeKeepsItsBootAsTheSourceBoot() throws Exception {
        var env = new Envelope("v", "legacy", 9, "signal", new byte[]{1}, "old-topic");
        assertThat(env.sourceBootId()).isEqualTo("legacy");
        var wire = read(DlqRecord.of(env, DlqRecord.ErrorClass.PARSE_FAILURE, "decode", "bad"));
        assertThat(wire.getSourceBootId()).isEqualTo("legacy");
        assertThat(wire.hasSourcePartition()).isFalse();
        assertThat(wire.hasSourceOffset()).isFalse();
    }

}
