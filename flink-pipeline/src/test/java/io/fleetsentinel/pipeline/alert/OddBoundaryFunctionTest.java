package io.fleetsentinel.pipeline.alert;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.alert.AlertEvent.Type;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.source.TelemetryRecordMapper;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class OddBoundaryFunctionTest {
    private static KeyedOneInputStreamOperatorTestHarness<String, Decoded, AlertEvent> harness(long sustainedAfterMs)
            throws Exception {
        var bounds = new GeoBounds(1, 2, 3, 4);
        var detector = new OddBoundaryFunction(Map.of("test-map", bounds, "other-map", bounds), sustainedAfterMs);
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(detector), Decoded::vehicleId, Types.STRING);
    }

    @Test
    void emitsOneExitThenSustainedAndRecovery() throws Exception {
        try (var harness = harness(30_000)) {
            harness.open();
            harness.setProcessingTime(1_000);
            harness.processElement(new StreamRecord<>(pose(1, 1_000, 1.5, 3.5)));
            harness.processElement(new StreamRecord<>(pose(2, 2_000, 2.1, 3.5)));
            harness.processElement(new StreamRecord<>(pose(3, 3_000, 2.2, 3.5)));

            assertThat(types(harness)).containsExactly(Type.ODD_EXITED);

            for (int i = 4; i <= 32; i++) {
                harness.setProcessingTime(i * 1_000L - 2_000);
                harness.processElement(new StreamRecord<>(pose(i, i * 1_000L, 2.2, 3.5)));
            }
            harness.setProcessingTime(31_000);
            assertThat(types(harness)).containsExactly(Type.ODD_EXITED, Type.ODD_SUSTAINED);

            harness.processElement(new StreamRecord<>(pose(33, 33_000, 1.5, 3.5)));
            assertThat(types(harness)).containsExactly(
                    Type.ODD_EXITED, Type.ODD_SUSTAINED, Type.ODD_RETURNED);
        }
    }

    @Test
    void latePositionCannotReverseCurrentState() throws Exception {
        try (var harness = harness(30_000)) {
            harness.open();
            harness.processElement(new StreamRecord<>(pose(1, 1_000, 1.5, 3.5)));
            harness.processElement(new StreamRecord<>(pose(3, 3_000, 2.1, 3.5)));
            harness.processElement(new StreamRecord<>(pose(2, 2_000, 1.5, 3.5)));

            assertThat(types(harness)).containsExactly(Type.ODD_EXITED);
        }
    }

    @Test void silenceMustNotBeReportedAsSustainedExcursion() throws Exception {
        try (var h = harness(30_000)) {
            h.open();
            h.setProcessingTime(1_000);
            h.processElement(new StreamRecord<>(pose(1, 1_000, 2.1, 3.5)));
            h.setProcessingTime(31_000);
            assertThat(types(h)).containsExactly(Type.ODD_EXITED);
        }
    }

    @Test
    void freshnessDeadlineAndMapChangeBothStartANewObservation() throws Exception {
        try (var h = harness(30_000)) {
            h.open();
            h.setProcessingTime(1_000);
            h.processElement(new StreamRecord<>(pose(1, 1_000, 2.1, 3.5)));
            h.setProcessingTime(6_000);
            h.processElement(new StreamRecord<>(pose(2, 6_000, 1.5, 3.5)));
            h.processElement(new StreamRecord<>(pose(3, 7_000, 2.1, 3.5)));
            h.processElement(new StreamRecord<>(pose(4, 8_000, 1.5, 3.5, "other-map")));
            assertThat(types(h)).containsExactly(Type.ODD_EXITED, Type.ODD_EXITED);
        }
    }

    @Test
    void restoredTimerUsesFirstExitIdentityAndMostRecentPosition() throws Exception {
        try (var source = harness(3_000); var restored = harness(3_000)) {
            source.open();
            source.setProcessingTime(1_000);
            source.processElement(new StreamRecord<>(pose(1, 500, 2.1, 3.5)));
            source.setProcessingTime(2_000);
            source.processElement(new StreamRecord<>(pose(2, 1_500, 2.2, 3.6)));
            restored.initializeState(source.snapshot(1, 2_000));
            restored.open();
            restored.setProcessingTime(4_000);

            assertThat(restored.extractOutputValues()).singleElement().satisfies(alert -> {
                assertThat(alert.eventId()).isEqualTo("vehicle-1:ODD_SUSTAINED:boot-1:1");
                assertThat(alert.eventTimeMs()).isEqualTo(500);
                assertThat(alert.detectedAtMs()).isEqualTo(4_000);
                assertThat(alert.latitude()).isEqualTo(2.2);
                assertThat(alert.longitude()).isEqualTo(3.6);
            });
        }
    }

    private static List<Type> types(KeyedOneInputStreamOperatorTestHarness<String, Decoded, AlertEvent> harness) {
        return harness.extractOutputValues().stream().map(AlertEvent::type).toList();
    }

    private static Decoded pose(long seq, long eventTimeMs, double latitude, double longitude) {
        return pose(seq, eventTimeMs, latitude, longitude, "test-map");
    }

    private static Decoded pose(long seq, long eventTimeMs, double latitude, double longitude, String location) {
        var record = VehicleSignal.newBuilder().setSceneId("scene-1").setChannel("ego_pose")
                .setSensorTime(eventTimeMs * 1000).setLogTime(eventTimeMs * 1000)
                .putValuesStr("location", location).build();
        var envelope = new Envelope("vehicle-1", "boot-1", seq, "signal", new byte[0], "test");
        return TelemetryRecordMapper.signal(envelope, record, latitude, longitude);
    }
}
