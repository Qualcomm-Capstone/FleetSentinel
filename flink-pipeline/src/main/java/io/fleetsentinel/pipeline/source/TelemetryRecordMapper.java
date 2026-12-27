package io.fleetsentinel.pipeline.source;

import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.model.TelemetryData;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Protobuf 필드를 Flink에서 저장과 경보에 공통으로 쓰는 값으로 변환한다. */
public final class TelemetryRecordMapper {
    private TelemetryRecordMapper() {}

    public static Decoded signal(Envelope envelope, VehicleSignal record, Double latitude, Double longitude) {
        // Protobuf 전용 컬렉션이 Flink 직렬화 경계를 넘지 않도록 일반 컬렉션으로 복사한다.
        Map<String, List<Double>> vectors = new LinkedHashMap<>();
        record.getValuesVecMap().forEach((name, vector) -> vectors.put(name, new ArrayList<>(vector.getValuesList())));
        return new Decoded(envelope, new TelemetryData.Signal(
                record.getSceneId(), record.getChannel(), instant(record.getSensorTime()), instant(record.getLogTime()),
                new LinkedHashMap<>(record.getValuesNumMap()), vectors,
                new LinkedHashMap<>(record.getValuesStrMap()), latitude, longitude));
    }

    public static Decoded perception(Envelope envelope, PerceptionObject record, Double latitude, Double longitude) {
        return new Decoded(envelope, new TelemetryData.Perception(
                record.getSceneId(), record.getSampleId(), instant(record.getSensorTime()),
                record.getTrackId(), record.getCategory(), record.hasAttribute() ? record.getAttribute() : null,
                record.getCenterX(), record.getCenterY(), record.getCenterZ(),
                record.getSizeW(), record.getSizeL(), record.getSizeH(),
                record.getRotW(), record.getRotX(), record.getRotY(), record.getRotZ(),
                record.getVisibility(), record.getNumLidarPts(), record.getNumRadarPts(), latitude, longitude));
    }

    public static Decoded segment(Envelope envelope, SegmentRef record) {
        return new Decoded(envelope, new TelemetryData.Segment(
                record.getSegmentId(), record.hasSceneId() ? record.getSceneId() : null, record.getBlobUri(),
                instant(record.getTStart()), instant(record.getTEnd()), new ArrayList<>(record.getSensorChannelsList()),
                record.getSizeBytes(), record.getChecksum(), record.getSampleCount(), record.getState().name(),
                record.hasDropReason() ? record.getDropReason() : null, new LinkedHashMap<>(record.getCalibrationMap())));
    }

    private static Instant instant(long micros) {
        return Instant.EPOCH.plus(micros, ChronoUnit.MICROS);
    }
}
