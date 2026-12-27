package io.fleetsentinel.pipeline.sink;

import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.TelemetryData;
import io.fleetsentinel.pipeline.model.TelemetryData.Perception;
import io.fleetsentinel.pipeline.model.TelemetryData.Segment;
import io.fleetsentinel.pipeline.model.TelemetryData.Signal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;

/** JDBC 0.9의 RowBinary에는 컬럼명이 없으므로 001-schema.sql의 물리 컬럼 순서를 지킨다. */
enum ClickHouseInsert {
    SIGNAL("fleet.signals_raw", Signal.class, List.of(
            column("scene_id", Signal::sceneId),
            column("channel", Signal::channel),
            column("sensor_time", row -> timestamp(row.sensorTime())),
            column("log_time", row -> timestamp(row.logTime())),
            column("ingest_time", row -> timestamp(Instant.now())),
            column("values_num", Signal::numbers),
            column("values_vec", Signal::vectors),
            column("values_str", Signal::strings),
            column("lat", Signal::latitude),
            column("lon", Signal::longitude))),

    PERCEPTION("fleet.perception_raw", Perception.class, List.of(
            column("scene_id", Perception::sceneId),
            column("sample_id", Perception::sampleId),
            column("sensor_time", row -> timestamp(row.sensorTime())),
            column("ingest_time", row -> timestamp(Instant.now())),
            column("track_id", Perception::trackId),
            column("category", Perception::category),
            column("attribute", Perception::attribute),
            column("center_x", Perception::centerX),
            column("center_y", Perception::centerY),
            column("center_z", Perception::centerZ),
            column("size_w", Perception::sizeW),
            column("size_l", Perception::sizeL),
            column("size_h", Perception::sizeH),
            column("rot_w", Perception::rotW),
            column("rot_x", Perception::rotX),
            column("rot_y", Perception::rotY),
            column("rot_z", Perception::rotZ),
            column("visibility", Perception::visibility),
            column("num_lidar_pts", Perception::numLidarPoints),
            column("num_radar_pts", Perception::numRadarPoints),
            column("lat", Perception::latitude),
            column("lon", Perception::longitude))),

    SEGMENT("fleet.segments_raw", Segment.class, List.of(
            column("segment_id", Segment::segmentId),
            column("scene_id", Segment::sceneId),
            column("blob_uri", Segment::blobUri),
            column("t_start", row -> timestamp(row.start())),
            column("t_end", row -> timestamp(row.end())),
            column("ingest_time", row -> timestamp(Instant.now())),
            column("sensor_channels", Segment::sensorChannels),
            column("size_bytes", Segment::sizeBytes),
            column("checksum", Segment::checksum),
            column("sample_count", Segment::sampleCount),
            column("state", Segment::state),
            column("drop_reason", Segment::dropReason),
            column("calibration", Segment::calibration)));

    private record Column<T>(String name, Function<T, ?> value) {}

    private static <T> Column<T> column(String name, Function<T, ?> value) {
        return new Column<>(name, value);
    }

    private final List<Column<Decoded>> columns;
    private final String sql;

    <T extends TelemetryData> ClickHouseInsert(String table, Class<T> type, List<Column<T>> payloadColumns) {
        // 세 테이블 모두 차량·기록 세대·순번이 앞에 오고 그 뒤에 종류별 컬럼이 이어진다.
        var ordered = new ArrayList<Column<Decoded>>();
        ordered.add(column("vehicle_id", Decoded::vehicleId));
        ordered.add(column("boot_id", Decoded::bootId));
        ordered.add(column("seq", Decoded::seq));
        for (var field : payloadColumns) {
            ordered.add(column(field.name(), row -> field.value().apply(type.cast(row.data()))));
        }
        columns = List.copyOf(ordered);
        // 동일한 목록에서 SQL과 바인딩 순서를 정해 컬럼을 추가할 때 인덱스가 어긋나지 않게 한다.
        String names = columns.stream().map(Column::name).collect(Collectors.joining(", "));
        String parameters = String.join(", ", Collections.nCopies(columns.size(), "?"));
        sql = "INSERT INTO " + table + " (" + names + ") VALUES (" + parameters + ")";
    }

    static ClickHouseInsert forKind(Decoded.Kind kind) {
        return switch (kind) {
            case SIGNAL -> SIGNAL;
            case PERCEPTION -> PERCEPTION;
            case SEGMENT -> SEGMENT;
        };
    }

    String sql() { return sql; }

    void bind(PreparedStatement statement, Decoded row) throws SQLException {
        for (int i = 0; i < columns.size(); i++) {
            statement.setObject(i + 1, columns.get(i).value().apply(row));
        }
    }

    private static OffsetDateTime timestamp(Instant time) {
        // Timestamp는 JVM의 로컬 시간대를 거치므로 UTC 오프셋을 명시해 전달한다.
        return time == null ? null : time.atOffset(ZoneOffset.UTC);
    }
}
