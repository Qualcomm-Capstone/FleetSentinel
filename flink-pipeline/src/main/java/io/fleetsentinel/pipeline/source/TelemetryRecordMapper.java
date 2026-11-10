package io.fleetsentinel.pipeline.source;

import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.model.TelemetryData;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Converts Protobuf wire messages to the stable Flink domain model. */
public final class TelemetryRecordMapper {
    private TelemetryRecordMapper() {}

    public static Decoded signal(Envelope envelope, VehicleSignal record, Double latitude, Double longitude) {
        Map<String, List<Double>> vectors = new LinkedHashMap<>();
        record.getValuesVecMap().forEach((name, vector) -> vectors.put(name, new ArrayList<>(vector.getValuesList())));
        return new Decoded(envelope, new TelemetryData.Signal(
                record.getSceneId(), record.getChannel(), instant(record.getSensorTime()), instant(record.getLogTime()),
                new LinkedHashMap<>(record.getValuesNumMap()), vectors, new LinkedHashMap<>(record.getValuesStrMap()), latitude, longitude));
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
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1000);
    }
}
