package io.fleetsentinel.pipeline.sink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.gateway.proto.DoubleVector;
import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.source.TelemetryRecordMapper;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Protobuf → 타입 모델 → Flink 직렬화 → INSERT의 모든 컬럼을 대조한다. */
class ClickHouseInsertTest {
    private final Envelope envelope = new Envelope("v1", "boot", 7, "test", new byte[0], "test");
    private static final long MICROS = 1_700_000_000_123456L;
    private static final OffsetDateTime TIME = OffsetDateTime.parse("2023-11-14T22:13:20.123456Z");

    @Test
    void checksBatchSizeBeforeConnecting() {
        for (int size : List.of(-1, 0)) {
            assertThatThrownBy(() -> new ClickHouseSink("unused", "user", "password", size))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch-size");
        }
        assertThatNoException().isThrownBy(() -> new ClickHouseSink("unused", "user", "password", 1));
    }

    @Test
    void signalColumnsKeepTypedValuesAndNullCoordinates() throws Exception {
        var vector = List.of(30.0051493062403, 47.50000002318815, 0.29068038472891716);
        var wire = signal().putValuesNum("speed", 3.5)
                .putValuesVec("translation", DoubleVector.newBuilder().addAllValues(vector).build())
                .putValuesStr("location", "test").build();
        var record = VehicleSignal.parseFrom(wire.toByteArray());
        Decoded decoded = roundTrip(TelemetryRecordMapper.signal(envelope, record, 0.0, null));
        assertThat(decoded.signalNumber("speed")).isEqualTo(3.5);
        assertThat(decoded.signalLocation()).isEqualTo("test");
        assertColumns(decoded, fields(
                "scene_id", "scene_id", "channel", "ego_pose", "sensor_time", TIME, "log_time", TIME,
                "values_num", Map.of("speed", 3.5), "values_vec", Map.of("translation", vector),
                "values_str", Map.of("location", "test"), "lat", 0.0, "lon", null));
    }

    @Test
    void perceptionColumnsKeepGeometryAndNullableAttribute() throws Exception {
        var record = perception();
        Decoded decoded = roundTrip(TelemetryRecordMapper.perception(envelope, record, null, 0.0));
        assertColumns(decoded, fields(
                "scene_id", "scene_id", "sample_id", "sample_id", "sensor_time", TIME,
                "track_id", "track_id", "category", "category", "attribute", null,
                "center_x", 6.25, "center_y", 7.25, "center_z", 8.25,
                "size_w", 9.25, "size_l", 10.25, "size_h", 11.25,
                "rot_w", 12.25, "rot_x", 13.25, "rot_y", 14.25, "rot_z", 15.25,
                "visibility", "visibility", "num_lidar_pts", 17, "num_radar_pts", 18,
                "lat", null, "lon", 0.0));
    }

    @Test
    void segmentColumnsKeepTimesAndCalibration() throws Exception {
        var record = segment().setSizeBytes(1024).build();
        Decoded decoded = roundTrip(TelemetryRecordMapper.segment(envelope, record));
        assertColumns(decoded, fields(
                "segment_id", "segment_id", "scene_id", null, "blob_uri", "blob_uri",
                "t_start", TIME, "t_end", TIME, "sensor_channels", List.of("CAM"),
                "size_bytes", 1024L, "checksum", "checksum", "sample_count", 8,
                "state", "UPLOADED", "drop_reason", null, "calibration", Map.of("CAM", "{}")));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_CLICKHOUSE_INTEGRATION", matches = "1")
    void realSinkKeepsPrecisionAndWritesAllThreePayloadKinds() throws Exception {
        String url = System.getenv("CLICKHOUSE_TEST_URL");
        assertThat(url).as("disposable ClickHouse with repository schema").isNotBlank();
        String vehicle = "jdbc-regression-" + UUID.randomUUID();
        var identity = new Envelope(vehicle, "boot", 0, "test", new byte[0], "test");
        double precise = 3.022550142306524e-5;
        var signal = signal().putValuesNum("speed", precise)
                .putValuesVec("translation", DoubleVector.newBuilder()
                        .addAllValues(List.of(precise, 47.50000002318815, 0.29)).build())
                .putValuesStr("note", "quote'\\slash\nline").build();
        var perception = perception();
        var segment = segment().build();

        try (var harness = sinkHarness(url, 3)) {
            harness.open();
            harness.processElement(TelemetryRecordMapper.signal(identity, signal, 0.0, null), 0);
            harness.processElement(TelemetryRecordMapper.perception(identity, perception, null, 0.0), 0);
            assertThat(signalCount(url, vehicle)).isZero();
            // 세 종류가 한 행씩 쌓이면 전체 배치가 가득 찬다.
            harness.processElement(TelemetryRecordMapper.segment(identity, segment), 0);
            assertThat(signalCount(url, vehicle)).isEqualTo(1);
        }
        // FINAL 뷰에서는 중복이 가려지므로 종료 시 재삽입 여부는 원본 테이블로 확인한다.
        assertThat(signalCount(url, vehicle)).isEqualTo(1);
        try (var connection = testConnection(url);
             var statement = connection.createStatement()) {
            // RowBinary를 읽을 때 값이 밀리지 않도록 실제 테이블과 INSERT의 컬럼 순서를 비교한다.
            for (var insert : ClickHouseInsert.values()) {
                String table = insert.sql().split("\\s+")[2];
                String columns = insert.sql().substring(insert.sql().indexOf('(') + 1, insert.sql().indexOf(')'));
                var expectedColumns = java.util.Arrays.stream(columns.split(",")).map(String::trim).toList();
                var actualColumns = new java.util.ArrayList<String>();
                try (var schema = statement.executeQuery("DESCRIBE TABLE " + table)) {
                    while (schema.next()) actualColumns.add(schema.getString("name"));
                }
                assertThat(actualColumns).isEqualTo(expectedColumns);
            }
            try (var rows = statement.executeQuery("SELECT values_num['speed'], values_vec['translation'][1], "
                    + "values_vec['translation'][2], toUnixTimestamp64Micro(sensor_time), values_str['note'], "
                    + "isNull(lon) FROM fleet.signals WHERE vehicle_id='" + vehicle + "'")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getDouble(1)).isEqualTo(precise);
                assertThat(rows.getDouble(2)).isEqualTo(precise);
                assertThat(rows.getDouble(3)).isEqualTo(47.50000002318815);
                assertThat(rows.getLong(4)).isEqualTo(MICROS);
                assertThat(rows.getString(5)).isEqualTo("quote'\\slash\nline");
                assertThat(rows.getInt(6)).isEqualTo(1);
                assertThat(rows.next()).isFalse();
            }
            try (var rows = statement.executeQuery("SELECT center_x, isNull(attribute), num_lidar_pts, "
                    + "toUnixTimestamp64Micro(sensor_time) FROM fleet.perception WHERE vehicle_id='" + vehicle + "'")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getDouble(1)).isEqualTo(6.25);
                assertThat(rows.getInt(2)).isEqualTo(1);
                assertThat(rows.getInt(3)).isEqualTo(17);
                assertThat(rows.getLong(4)).isEqualTo(MICROS);
                assertThat(rows.next()).isFalse();
            }
            try (var rows = statement.executeQuery("SELECT sensor_channels[1], calibration['CAM'], "
                    + "toUnixTimestamp64Micro(t_start), isNull(scene_id), toString(state) "
                    + "FROM fleet.segments WHERE vehicle_id='" + vehicle + "'")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("CAM");
                assertThat(rows.getString(2)).isEqualTo("{}");
                assertThat(rows.getLong(3)).isEqualTo(MICROS);
                assertThat(rows.getInt(4)).isEqualTo(1);
                assertThat(rows.getString(5)).isEqualTo("UPLOADED");
                assertThat(rows.next()).isFalse();
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_CLICKHOUSE_INTEGRATION", matches = "1")
    void closeDoesNotReinsertSignalsAfterSegmentWriteFails() throws Exception {
        String url = System.getenv("CLICKHOUSE_TEST_URL");
        String vehicle = "partial-batch-" + UUID.randomUUID();
        var identity = new Envelope(vehicle, "boot", 2, "test", new byte[0], "test");
        // segments_raw의 Enum8에는 UPLOADED와 DROPPED만 있어 두 번째 테이블의 바인딩만 실패한다.
        var invalid = TelemetryRecordMapper.segment(identity, segment().clearState().build());
        var harness = sinkHarness(url, 2);
        SignalWrites beforeClose;
        try {
            harness.open();
            harness.processElement(signalRow(vehicle, 1), 0);
            assertThatThrownBy(() -> harness.processElement(invalid, 0)).hasStackTraceContaining("STATE_UNSPECIFIED");
            beforeClose = signalWrites(url, vehicle);
            assertThat(beforeClose.count()).isEqualTo(1);
        } finally {
            assertThatThrownBy(harness::close).hasStackTraceContaining("STATE_UNSPECIFIED");
        }
        // 백그라운드 병합이 중복 행을 지워도 재삽입했다면 최신 저장 시각이 달라진다.
        assertThat(signalWrites(url, vehicle)).isEqualTo(beforeClose);
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_CLICKHOUSE_INTEGRATION", matches = "1")
    void flushesAnIdleTailAtFirstRowsDeadlineAndRearmsAfterCheckpoint() throws Exception {
        String url = System.getenv("CLICKHOUSE_TEST_URL");
        String vehicle = "flush-regression-" + UUID.randomUUID();
        try (var harness = sinkHarness(url, 1000)) {
            harness.open();
            harness.setProcessingTime(1000);
            harness.processElement(signalRow(vehicle, 1), 0);
            harness.setProcessingTime(1499);
            harness.processElement(signalRow(vehicle, 2), 0);
            assertThat(signalCount(url, vehicle)).isZero();
            harness.setProcessingTime(1500);
            assertThat(signalCount(url, vehicle)).isEqualTo(2);

            harness.setProcessingTime(2000);
            harness.processElement(signalRow(vehicle, 3), 0);
            // Sink V2는 체크포인트 배리어를 전달하기 전에 미저장 행을 쓴다.
            harness.prepareSnapshotPreBarrier(1);
            assertThat(signalCount(url, vehicle)).isEqualTo(3);
            harness.snapshot(1, 2000);
            harness.setProcessingTime(2250);
            harness.processElement(signalRow(vehicle, 4), 0);
            harness.setProcessingTime(2500);
            assertThat(signalCount(url, vehicle)).isEqualTo(3);
            harness.setProcessingTime(2750);
            assertThat(signalCount(url, vehicle)).isEqualTo(4);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_CLICKHOUSE_INTEGRATION", matches = "1")
    void fullBatchWritesImmediatelyAndNextRowGetsItsOwnDeadline() throws Exception {
        String url = System.getenv("CLICKHOUSE_TEST_URL");
        String vehicle = "batch-regression-" + UUID.randomUUID();
        try (var harness = sinkHarness(url, 1000)) {
            harness.open();
            harness.setProcessingTime(1000);
            for (int seq = 1; seq < 1000; seq++) {
                harness.processElement(signalRow(vehicle, seq), 0);
            }
            assertThat(signalCount(url, vehicle)).isZero();
            harness.processElement(signalRow(vehicle, 1000), 0);
            assertThat(signalCount(url, vehicle)).isEqualTo(1000);

            harness.setProcessingTime(1200);
            harness.processElement(signalRow(vehicle, 1001), 0);
            harness.setProcessingTime(1500);
            assertThat(signalCount(url, vehicle)).isEqualTo(1000);
            harness.setProcessingTime(1700);
            assertThat(signalCount(url, vehicle)).isEqualTo(1001);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_CLICKHOUSE_INTEGRATION", matches = "1")
    void endOfInputFlushesTheLastRowOnlyOnce() throws Exception {
        String url = System.getenv("CLICKHOUSE_TEST_URL");
        String vehicle = "end-input-" + UUID.randomUUID();
        SignalWrites beforeClose;
        try (var harness = sinkHarness(url, 2)) {
            harness.open();
            harness.processElement(signalRow(vehicle, 1), 0);
            assertThat(signalCount(url, vehicle)).isZero();
            harness.endInput();
            beforeClose = signalWrites(url, vehicle);
            assertThat(beforeClose.count()).isEqualTo(1);
        }
        assertThat(signalWrites(url, vehicle)).isEqualTo(beforeClose);
    }

    private static OneInputStreamOperatorTestHarness<Decoded, ?> sinkHarness(String url, int batchSize)
            throws Exception {
        var sink = new ClickHouseSink(url, "fleet", "fleet", batchSize);
        return new OneInputStreamOperatorTestHarness<>(new SinkWriterOperatorFactory<>(sink));
    }

    private static Connection testConnection(String url) throws SQLException {
        var properties = new Properties();
        properties.setProperty("user", "fleet");
        properties.setProperty("password", "fleet");
        return new com.clickhouse.jdbc.Driver().connect(url, properties);
    }

    private static Decoded signalRow(String vehicle, long seq) {
        var identity = new Envelope(vehicle, "boot", seq, "test", new byte[0], "test");
        return TelemetryRecordMapper.signal(identity, signal().build(), 0.0, null);
    }

    private static long signalCount(String url, String vehicle) throws Exception {
        return signalWrites(url, vehicle).count();
    }

    private record SignalWrites(long count, long lastIngestMicros) {}

    private static SignalWrites signalWrites(String url, String vehicle) throws Exception {
        String sql = "SELECT count(), max(toUnixTimestamp64Micro(ingest_time)) "
                + "FROM fleet.signals_raw WHERE vehicle_id = ?";
        try (var conn = testConnection(url);
             var stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, vehicle);
            try (var result = stmt.executeQuery()) {
                result.next();
                return new SignalWrites(result.getLong(1), result.getLong(2));
            }
        }
    }

    private static Decoded roundTrip(Decoded input) throws Exception {
        var serializer = TypeInformation.of(Decoded.class).createSerializer(new ExecutionConfig().getSerializerConfig());
        var bytes = new DataOutputSerializer(1024);
        serializer.serialize(input, bytes);
        Decoded output = serializer.deserialize(new DataInputDeserializer(bytes.getCopyOfBuffer()));
        assertThat(output.eventTimeMillis()).isEqualTo(TIME.toInstant().toEpochMilli());
        return output;
    }

    private static void assertColumns(Decoded row, Map<String, Object> expected) throws Exception {
        ClickHouseInsert insert = ClickHouseInsert.forKind(row.kind());
        String columns = insert.sql().substring(insert.sql().indexOf('(') + 1, insert.sql().indexOf(')'));
        String[] names = columns.split(",\\s*");
        Map<String, Object> actual = new LinkedHashMap<>();
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(
                ClickHouseInsertTest.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
                (proxy, method, args) -> {
                    if (method.getName().startsWith("set")) {
                        actual.put(names[(int) args[0] - 1].trim(), args[1]);
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        Instant before = Instant.now();
        insert.bind(statement, row);
        var ingestTime = (OffsetDateTime) actual.remove("ingest_time");
        assertThat(ingestTime.getOffset()).isEqualTo(java.time.ZoneOffset.UTC);
        assertThat(ingestTime.toInstant()).isBetween(before, Instant.now());
        expected.put("vehicle_id", "v1");
        expected.put("boot_id", "boot");
        expected.put("seq", 7L);
        assertThat(actual).containsExactlyInAnyOrderEntriesOf(expected);
        assertThat(insert.sql().chars().filter(c -> c == '?').count()).isEqualTo(names.length);
    }

    private static VehicleSignal.Builder signal() {
        return VehicleSignal.newBuilder().setSceneId("scene_id").setChannel("ego_pose")
                .setSensorTime(MICROS).setLogTime(MICROS);
    }

    private static PerceptionObject perception() {
        return PerceptionObject.newBuilder().setSceneId("scene_id").setSampleId("sample_id")
                .setTrackId("track_id").setCategory("category").setVisibility("visibility").setSensorTime(MICROS)
                .setCenterX(6.25).setCenterY(7.25).setCenterZ(8.25).setSizeW(9.25).setSizeL(10.25).setSizeH(11.25)
                .setRotW(12.25).setRotX(13.25).setRotY(14.25).setRotZ(15.25)
                .setNumLidarPts(17).setNumRadarPts(18).build();
    }

    private static SegmentRef.Builder segment() {
        return SegmentRef.newBuilder().setSegmentId("segment_id").setBlobUri("blob_uri")
                .setTStart(MICROS).setTEnd(MICROS).addSensorChannels("CAM")
                .setChecksum("checksum").setState(SegmentRef.State.UPLOADED)
                .setSampleCount(8).setSizeBytes(MICROS).putCalibration("CAM", "{}");
    }

    private static Map<String, Object> fields(Object... pairs) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) result.put((String) pairs[i], pairs[i + 1]);
        return result;
    }
}
