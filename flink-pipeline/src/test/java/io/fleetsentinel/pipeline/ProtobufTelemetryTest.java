package io.fleetsentinel.pipeline;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.gateway.proto.DoubleVector;
import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.model.TelemetryData;
import io.fleetsentinel.pipeline.transform.DecodeFunction;
import java.util.Map;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class ProtobufTelemetryTest {
    @Test
    void decodesSignalAndPerceptionFromKafkaAndKeepsInvalidBytesInDlq() throws Exception {
        try (var harness = new OneInputStreamOperatorTestHarness<Envelope, Decoded>(
                new ProcessOperator<>(new DecodeFunction()))) {
            harness.open();
            var signal = VehicleSignal.newBuilder().setSceneId("scene").setChannel("ms_imu")
                    .setSensorTime(12_345).setLogTime(12_346).putValuesNum("speed_mps", 12.5)
                    .putValuesVec("linear_accel", DoubleVector.newBuilder().addValues(0.123456789).build())
                    .build();
            var perception = PerceptionObject.newBuilder().setSceneId("scene").setSampleId("sample")
                    .setTrackId("track").setSensorTime(12_345).setCategory("vehicle.car")
                    .setSizeW(1).setSizeL(2).setSizeH(1).setRotW(1).build();

            harness.processElement(new StreamRecord<>(record("SIGNAL", signal.toByteArray())));
            harness.processElement(new StreamRecord<>(record("PERCEPTION", perception.toByteArray())));
            var malformed = new byte[]{0x0a, 0x7f};
            harness.processElement(new StreamRecord<>(record("SIGNAL", malformed)));

            var output = harness.extractOutputValues();
            assertThat(output).hasSize(2);
            var decodedSignal = (TelemetryData.Signal) output.get(0).data();
            assertThat(decodedSignal.numbers()).containsEntry("speed_mps", 12.5);
            assertThat(decodedSignal.vectors().get("linear_accel")).containsExactly(0.123456789);
            var decodedPerception = (TelemetryData.Perception) output.get(1).data();
            assertThat(decodedPerception.trackId()).isEqualTo("track");
            assertThat(decodedPerception.attribute()).isNull();
            assertThat(harness.getSideOutput(PipelineSupport.DLQ))
                    .singleElement().satisfies(dlq -> assertThat(dlq.getValue().originalPayload()).isEqualTo(malformed));
        }
    }

    @Test
    void decodesClipReferenceAndQuarantinesRecordsWithNoFormatHeader() throws Exception {
        var current = SegmentRef.newBuilder().setSegmentId("new").setBlobUri("s3://bucket/new.mcap")
                .setTStart(100).setTEnd(200).addSensorChannels("/camera/front")
                .setSizeBytes(16).setChecksum("a".repeat(64)).setSampleCount(1)
                .setState(SegmentRef.State.UPLOADED).putCalibration("CAM_FRONT", "{}").build();
        try (var harness = new OneInputStreamOperatorTestHarness<Envelope, Decoded>(
                new ProcessOperator<>(new DecodeFunction()))) {
            harness.open();
            var untagged = new Envelope("vehicle", "untagged", 0, "RECORD_KIND_SEGMENT_REF",
                    current.toByteArray(), "telemetry.records");
            harness.processElement(new StreamRecord<>(untagged));
            harness.processElement(new StreamRecord<>(record("SEGMENT_REF", current.toByteArray())));
            var output = harness.extractOutputValues();
            assertThat(output).hasSize(1);
            assertThat(harness.getSideOutput(PipelineSupport.DLQ)).hasSize(1);
            var newRef = (TelemetryData.Segment) output.get(0).data();
            assertThat(newRef.segmentId()).isEqualTo("new");
            assertThat(newRef.sceneId()).isNull();
            assertThat(newRef.state()).isEqualTo("UPLOADED");
            assertThat(newRef.calibration()).containsEntry("CAM_FRONT", "{}");
        }
    }

    private static Envelope record(String kind, byte[] payload) {
        var kafka = new ConsumerRecord<>("telemetry.records", 0, 0, "vehicle".getBytes(UTF_8), payload);
        Map.of("vehicle_id", "vehicle", "boot_id", "boot", "seq", "0",
                "kind", "RECORD_KIND_" + kind, "payload_format", "protobuf-v1")
                .forEach((key, value) -> kafka.headers().add(key, value.getBytes(UTF_8)));
        return Envelope.of(kafka);
    }
}
