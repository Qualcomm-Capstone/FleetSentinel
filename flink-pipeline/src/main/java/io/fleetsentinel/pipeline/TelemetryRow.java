package io.fleetsentinel.pipeline;

import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.TelemetryData;
import java.util.Locale;
import java.util.function.Function;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.java.typeutils.runtime.kryo.KryoSerializer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RawValueData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

/** SQL은 개별 열로 필터링하고, 저장·경보 연산자는 observation에서 검증된 객체 전체를 꺼낸다. */
enum TelemetryRow {
    VEHICLE_ID(DataTypes.STRING(), row -> StringData.fromString(row.vehicleId())),
    BOOT_ID(DataTypes.STRING(), row -> StringData.fromString(row.bootId())),
    SEQ(DataTypes.BIGINT(), Decoded::seq),
    STREAM_ID(DataTypes.STRING(), row -> StringData.fromString(row.streamId())),
    SOURCE_BOOT_ID(DataTypes.STRING(), row -> StringData.fromString(row.sourceBootId())),
    REPORT_INTERVAL_MS(DataTypes.BIGINT(), Decoded::reportIntervalMs),
    KIND(DataTypes.STRING(), row -> StringData.fromString(row.kind().name())),
    CHANNEL(DataTypes.STRING(), row -> row.data() instanceof TelemetryData.Signal signal
            ? StringData.fromString(signal.channel()) : null),
    OBSERVED_AT(DataTypes.TIMESTAMP_LTZ(6), row -> TimestampData.fromInstant(row.data().eventTime())),
    SPEED_MPS(DataTypes.DOUBLE(), row -> row.signalNumber("speed_mps")),
    LAT(DataTypes.DOUBLE(), Decoded::latitude),
    LON(DataTypes.DOUBLE(), Decoded::longitude),
    // Gateway가 다른 클래스 로더로 DDL을 복원해도 되도록 RAW 타입에 Decoded 클래스 이름을 넣지 않는다.
    OBSERVATION(DataTypes.RAW(Object.class, observationSerializer()), RawValueData::fromObject),
    // 정상 기록에는 비워 두고 실패한 기록만 직렬화한 DlqEnvelope를 담는다.
    PAYLOAD(DataTypes.BYTES(), row -> null);

    private static final TelemetryRow[] FIELDS = values();
    private final DataType type;
    private final Function<Decoded, ?> getter;

    TelemetryRow(DataType type, Function<Decoded, ?> getter) {
        this.type = type;
        this.getter = getter;
    }

    static void validate(RowType schema, boolean dlq) {
        // RowData는 열 번호로 접근하므로 sources/telemetry.sql의 선언 순서까지 대조한다.
        var fields = dlq ? new TelemetryRow[]{PAYLOAD} : FIELDS;
        if (schema.getFieldCount() != fields.length) {
            throw new ValidationException("Expected " + fields.length + " fleet columns, got " + schema);
        }
        for (int i = 0; i < fields.length; i++) {
            var field = fields[i];
            String name = field.name().toLowerCase(Locale.ROOT);
            var actual = schema.getFields().get(i);
            if (!name.equals(actual.getName()) || !field.type.getLogicalType().equals(actual.getType())) {
                throw new ValidationException("Expected " + name + " " + field.type + " at fleet column " + (i + 1)
                        + ", got " + actual);
            }
        }
    }

    static RowData observation(Decoded row) {
        var result = new GenericRowData(FIELDS.length);
        for (var field : FIELDS) {
            result.setField(field.ordinal(), field.getter.apply(row));
        }
        return result;
    }

    static RowData failure(byte[] payload) {
        var row = new GenericRowData(FIELDS.length);
        row.setField(KIND.ordinal(), StringData.fromString("DLQ"));
        row.setField(PAYLOAD.ordinal(), payload);
        return row;
    }

    static LogicalType observationType() {
        return OBSERVATION.type.getLogicalType();
    }

    private static KryoSerializer<Object> observationSerializer() {
        return new KryoSerializer<>(Object.class, new SerializerConfigImpl());
    }

    static MapFunction<RowData, Decoded> extractObservation() {
        // 같은 태스크에서는 객체를 재사용한다. 네트워크를 건너 바이트로 도착하면 여기서 복원한다.
        var serializer = observationSerializer();
        return row -> Decoded.class.cast(row.getRawValue(OBSERVATION.ordinal()).toObject(serializer));
    }
}
