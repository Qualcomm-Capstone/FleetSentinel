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

/** SQL filters use named columns. Sinks consume the validated object, including fields outside the projection. */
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
    // Gateway restores the DDL in a separate class loader. Keep user classes out of the type snapshot.
    OBSERVATION(DataTypes.RAW(Object.class, observationSerializer()), RawValueData::fromObject),
    PAYLOAD(DataTypes.BYTES(), row -> null); // Serialized DlqEnvelope for rejected records only.

    private static final TelemetryRow[] FIELDS = values();
    private final DataType type;
    private final Function<Decoded, ?> getter;

    TelemetryRow(DataType type, Function<Decoded, ?> getter) {
        this.type = type;
        this.getter = getter;
    }

    static void validate(RowType schema, boolean dlq) {
        var fields = dlq ? new TelemetryRow[]{PAYLOAD} : FIELDS;
        if (schema.getFieldCount() != fields.length) {
            throw new ValidationException("Expected " + fields.length + " fleet columns, got " + schema);
        }
        for (int i = 0; i < fields.length; i++) {
            var field = fields[i];
            String name = field.name().toLowerCase(Locale.ROOT);
            if (!name.equals(schema.getFieldNames().get(i)) || !field.type.getLogicalType().equals(schema.getTypeAt(i))) {
                throw new ValidationException("Expected " + name + " " + field.type + " at fleet column " + (i + 1)
                        + ", got " + schema.getFields().get(i));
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
        // Chained operators can reuse the object. A shuffle may have materialized RAW as binary.
        var serializer = observationSerializer();
        return row -> Decoded.class.cast(row.getRawValue(OBSERVATION.ordinal()).toObject(serializer));
    }
}
