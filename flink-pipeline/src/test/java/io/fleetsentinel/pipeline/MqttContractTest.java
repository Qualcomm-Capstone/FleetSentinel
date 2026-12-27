package io.fleetsentinel.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.alert.AlertEvent;
import io.fleetsentinel.pipeline.alert.GeoBounds;
import io.fleetsentinel.pipeline.alert.OddBoundaryFunction;
import io.fleetsentinel.pipeline.alert.VehicleMonitorFunction;
import io.fleetsentinel.pipeline.dedup.DedupFunction;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.source.TelemetryRecordMapper;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class MqttContractTest {
    static Envelope envelope(String stream, String boot, long seq, int interval) {
        return envelope(stream, boot, seq, interval, "source-boot");
    }

    static Envelope envelope(String stream, String boot, long seq, int interval, String sourceBoot) {
        var record = new ConsumerRecord<byte[], byte[]>("test", 0, seq, "v1".getBytes(), new byte[0]);
        Map.of("vehicle_id", "v1", "boot_id", boot, "seq", Long.toString(seq),
                "kind", "RECORD_KIND_SIGNAL", "payload_format", "protobuf-v1", "stream_id", stream,
                "report_interval_ms", Integer.toString(interval), "source_boot_id", sourceBoot)
                .forEach((key, value) -> record.headers().add(key, value.getBytes(StandardCharsets.UTF_8)));
        return Envelope.of(record);
    }

    static Decoded signal(Envelope env, long time) throws Exception {
        return signal(env, time, 3.0);
    }

    static Decoded signal(Envelope env, long time, double speed) throws Exception {
        var record = VehicleSignal.newBuilder().setSceneId("test").setChannel("fleet_status")
                .setSensorTime(time * 1000).setLogTime(time * 1000)
                .putAllValuesNum(Map.of("speed_mps", speed, "mission_active", 1.0,
                        "planned_stop", 0.0, "sensor_healthy", 1.0))
                .putValuesStr("mission_id", "m1").build();
        return TelemetryRecordMapper.signal(env, record, null, null);
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, Decoded, Decoded> dedupHarness(int size) throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new DedupFunction(size)), Decoded::dedupKey, Types.STRING);
    }

    @Test void streamAndBootHaveIndependentDedupNamespaces() throws Exception {
        try (var h = dedupHarness(8)) {
            h.open();
            var status = signal(envelope("status", "a", 0, 1000), 1000);
            var history = signal(envelope("history", "b", 0, 1000), 1000);
            h.processElement(new StreamRecord<>(status));
            h.processElement(new StreamRecord<>(history));
            h.processElement(new StreamRecord<>(status));
            h.processElement(new StreamRecord<>(signal(envelope("history", "b", 20, 1000), 1000)));
            // 창 밖의 오래된 기록도 처음 도착했을 수 있으므로 저장 단계까지 보낸다.
            h.processElement(new StreamRecord<>(signal(envelope("history", "b", 1, 1000), 1000)));
            assertThat(h.extractOutputValues()).hasSize(4);
        }
    }

    @Test
    void restoredWindowAcceptsTheGapButRejectsReplayedSequences() throws Exception {
        try (var original = dedupHarness(8); var restored = dedupHarness(8)) {
            original.open();
            var first = signal(envelope("status", "a", 10, 1000), 1000);
            var latest = signal(envelope("status", "a", 12, 1000), 3000);
            original.processElement(new StreamRecord<>(first));
            original.processElement(new StreamRecord<>(latest));

            // 10과 12 사이의 빈칸도 복구되어야 지연 도착한 11을 한 번만 받는다.
            restored.initializeState(original.snapshot(1, 3000));
            restored.open();
            var late = signal(envelope("status", "a", 11, 1000), 2000);
            restored.processElement(new StreamRecord<>(first));
            restored.processElement(new StreamRecord<>(late));
            restored.processElement(new StreamRecord<>(late));
            restored.processElement(new StreamRecord<>(latest));
            assertThat(restored.extractOutputValues()).extracting(Decoded::seq).containsExactly(11L);
        }
    }

    @ParameterizedTest
    @CsvSource({"16,8,2", "8,16,0"})
    void restoredAndNewKeysUseTheSameWindow(int oldSize, int newSize, int retriesForwarded) throws Exception {
        try (var before = dedupHarness(oldSize); var after = dedupHarness(newSize)) {
            before.open();
            var original = signal(envelope("status", "a", 0, 500), 1_000);
            before.processElement(new StreamRecord<>(original));
            after.initializeState(before.snapshot(1, 1_000));
            after.open();

            // a는 복원한 키, b는 새 키다. 10까지 진행한 뒤 0을 재전송하면 새 창 크기로 판정해야 한다.
            var fresh = signal(envelope("status", "b", 0, 500), 1_000);
            after.processElement(new StreamRecord<>(fresh));
            after.processElement(new StreamRecord<>(signal(envelope("status", "a", 10, 500), 2_000)));
            after.processElement(new StreamRecord<>(signal(envelope("status", "b", 10, 500), 2_000)));
            after.getOutput().clear();
            after.processElement(new StreamRecord<>(original));
            after.processElement(new StreamRecord<>(fresh));
            assertThat(after.extractOutputValues()).hasSize(retriesForwarded);
        }
    }

    @Test void invalidReportingIntervalIsRejected() {
        assertThatThrownBy(() -> envelope("status", "b", 0, 999999)).isInstanceOf(IllegalArgumentException.class);
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, Decoded, AlertEvent> monitorHarness(long staleAfterMs)
            throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new VehicleMonitorFunction(3_000, staleAfterMs)), Decoded::vehicleId, Types.STRING);
    }

    @ParameterizedTest
    @CsvSource({"2000,500,2000", "5000,500,5000", "10000,500,10000", "2000,10000,30000"})
    void recoveryAndTimeoutUseTheSameFreshnessLimit(long timeoutMs, int intervalMs, long freshnessMs)
            throws Exception {
        try (var h = monitorHarness(timeoutMs)) {
            h.open();
            h.setProcessingTime(1_000);
            h.processElement(new StreamRecord<>(signal(envelope("status", "a", 0, intervalMs), 1_000)));
            long deadline = 1_000 + freshnessMs;
            h.setProcessingTime(deadline - 1);
            h.processElement(new StreamRecord<>(signal(envelope("history", "b", 0, intervalMs), deadline - 1)));
            assertThat(h.extractOutputValues()).isEmpty();
            h.setProcessingTime(deadline);
            assertThat(h.extractOutputValues()).extracting(AlertEvent::type).containsExactly(AlertEvent.Type.TELEMETRY_STALE);

            // 유효 시간이 정확히 지난 기록은 복구시킬 수 없고 1ms 더 최근의 기록은 유효하다.
            h.setProcessingTime(deadline + 1_000);
            h.processElement(new StreamRecord<>(signal(envelope("status", "a", 1, intervalMs), 2_000)));
            h.processElement(new StreamRecord<>(signal(envelope("status", "a", 2, intervalMs), 2_001)));
            assertThat(h.extractOutputValues()).extracting(AlertEvent::sourceSeq).containsExactly(0L, 2L);
            assertThat(h.extractOutputValues()).extracting(AlertEvent::type)
                    .containsExactly(AlertEvent.Type.TELEMETRY_STALE, AlertEvent.Type.TELEMETRY_RECOVERED);
        }
    }

    @Test
    void futureClockToleranceIsIndependentOfTheReportingInterval() throws Exception {
        try (var h = monitorHarness(10_000)) {
            h.open();
            h.setProcessingTime(1_000);
            h.processElement(new StreamRecord<>(signal(envelope("status", "a", 1, 10_000), 6_001)));
            h.processElement(new StreamRecord<>(signal(envelope("status", "a", 2, 10_000), 6_000)));
            h.setProcessingTime(31_000);
            assertThat(h.extractOutputValues()).extracting(AlertEvent::sourceSeq).containsExactly(2L);
        }
    }

    @Test
    void oddUsesItsOwnLocationFreshnessForIncomingPositions() throws Exception {
        var detector = new OddBoundaryFunction(Map.of("test", new GeoBounds(1, 2, 3, 4)), 30_000, 2_000);
        try (var h = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(detector), Decoded::vehicleId, Types.STRING)) {
            h.open();
            h.setProcessingTime(6_000);
            var pose = VehicleSignal.newBuilder().setChannel("ego_pose").putValuesStr("location", "test");
            var stale = TelemetryRecordMapper.signal(envelope("status", "a", 1, 500),
                    pose.setSensorTime(2_000_000).build(), 2.1, 3.5);
            var fresh = TelemetryRecordMapper.signal(envelope("status", "a", 2, 500),
                    pose.setSensorTime(4_001_000).build(), 2.1, 3.5);
            h.processElement(new StreamRecord<>(stale));
            h.processElement(new StreamRecord<>(fresh));
            assertThat(h.extractOutputValues()).extracting(AlertEvent::sourceSeq).containsExactly(2L);
        }
    }

    @Test void streamSwitchPreservesStopContinuityButSourceRestartResetsIt() throws Exception {
        try (var h = monitorHarness(5_000)) {
            h.open(); h.setProcessingTime(1000);
            h.processElement(new StreamRecord<>(signal(envelope("status", "storage-status", 0, 1000), 1000, 0)));
            h.setProcessingTime(4000);
            h.processElement(new StreamRecord<>(signal(envelope("event", "storage-event", 0, 1000), 4000, 0)));
            assertThat(h.extractOutputValues()).extracting(AlertEvent::type)
                    .containsExactly(AlertEvent.Type.UNPLANNED_STOP);
            assertThat(h.extractOutputValues().get(0).bootId()).isEqualTo("storage-event");
            h.setProcessingTime(4500);
            h.processElement(new StreamRecord<>(signal(envelope("status", "storage-status", 1, 1000), 4500, 0)));
            assertThat(h.extractOutputValues()).extracting(AlertEvent::type)
                    .containsExactly(AlertEvent.Type.UNPLANNED_STOP);
            h.setProcessingTime(5000);
            h.processElement(new StreamRecord<>(signal(envelope("event", "new-storage", 0, 1000, "restarted"), 5000, 0)));
            assertThat(h.extractOutputValues()).extracting(AlertEvent::type)
                    .containsExactly(AlertEvent.Type.UNPLANNED_STOP, AlertEvent.Type.STOP_CLEARED);
        }
    }

    @Test void sourceBootContinuitySurvivesCheckpointRestore() throws Exception {
        org.apache.flink.runtime.checkpoint.OperatorSubtaskState snapshot;
        try (var h = monitorHarness(5_000)) {
            h.open(); h.setProcessingTime(1000);
            h.processElement(new StreamRecord<>(signal(envelope("status", "storage-status", 0, 1000), 1000, 0)));
            snapshot = h.snapshot(1, 1000);
        }
        try (var h = monitorHarness(5_000)) {
            h.initializeState(snapshot); h.open(); h.setProcessingTime(4000);
            h.processElement(new StreamRecord<>(signal(envelope("event", "storage-event", 0, 1000), 4000, 0)));
            assertThat(h.extractOutputValues()).extracting(AlertEvent::type)
                    .containsExactly(AlertEvent.Type.UNPLANNED_STOP);
        }
    }
}
