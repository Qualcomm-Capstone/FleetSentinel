package io.fleetsentinel.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.source.TelemetryRecordMapper;
import java.time.Instant;
import java.util.List;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.junit.jupiter.api.Test;

class TelemetryRowTest {
    @Test
    void sqlRowPreservesMqttIdentityAndMicroseconds() throws Exception {
        var signal = VehicleSignal.newBuilder()
                .setChannel("fleet_status")
                .setSensorTime(1_700_000_000_123_456L)
                .putValuesNum("speed_mps", 12.3456789)
                .build();
        // This envelope has no signal bytes. Only the already mapped observation is available.
        var envelope = MqttContractTest.envelope("status", "boot", 17, 500, "original-boot");
        var input = TelemetryRecordMapper.signal(envelope, signal, 37.125, 127.25);

        var row = TelemetryRow.observation(input);
        assertThat(row.getTimestamp(TelemetryRow.OBSERVED_AT.ordinal(), 6).toInstant())
                .isEqualTo(Instant.ofEpochSecond(1_700_000_000, 123_456_000));
        assertThat(row.getString(TelemetryRow.CHANNEL.ordinal()).toString()).isEqualTo("fleet_status");
        assertThat(row.getDouble(TelemetryRow.SPEED_MPS.ordinal())).isEqualTo(12.3456789);
        assertThat(row.isNullAt(TelemetryRow.PAYLOAD.ordinal())).isTrue();
        assertThat(TelemetryRow.extractObservation().map(row)).isSameAs(input);
    }

    @Test
    void binarySqlRowsCarryAllThreeKindsWithoutProtobufBytes() throws Exception {
        var envelope = new Envelope("vehicle", "boot", 1, "test", null, "test");
        var signal = VehicleSignal.newBuilder().setChannel("ego_pose")
                .putValuesStr("location", "test").putValuesNum("speed_mps", 1.25).build();
        var object = PerceptionObject.newBuilder().setTrackId("track").setCenterX(0.125).build();
        var segment = SegmentRef.newBuilder().setSegmentId("clip").setStateValue(1)
                .addSensorChannels("CAM").putCalibration("CAM", "{}").build();
        var serializer = new RowDataSerializer(TelemetryRow.observationType());
        var extract = TelemetryRow.extractObservation();
        for (var input : List.of(TelemetryRecordMapper.signal(envelope, signal, null, 127.0),
                TelemetryRecordMapper.perception(envelope, object, null, null),
                TelemetryRecordMapper.segment(envelope, segment))) {
            int column = TelemetryRow.OBSERVATION.ordinal();
            var raw = TelemetryRow.observation(input).getRawValue(column);
            var binary = serializer.toBinaryRow(GenericRowData.of(raw));
            var received = new GenericRowData(TelemetryRow.values().length);
            received.setField(column, binary.getRawValue(0));
            assertThat(extract.map(received)).usingRecursiveComparison().isEqualTo(input);
        }
    }

    @Test
    void rejectedRecordsExposeOnlyTheDlqMarkerAndSerializedEnvelope() {
        byte[] serialized = {1, 3, 5};
        var row = TelemetryRow.failure(serialized);
        assertThat(row.getString(TelemetryRow.KIND.ordinal()).toString()).isEqualTo("DLQ");
        assertThat(row.getBinary(TelemetryRow.PAYLOAD.ordinal())).isEqualTo(serialized);
        for (var field : TelemetryRow.values()) {
            if (field != TelemetryRow.KIND && field != TelemetryRow.PAYLOAD) {
                assertThat(row.isNullAt(field.ordinal())).as(field.name()).isTrue();
            }
        }
    }
}
