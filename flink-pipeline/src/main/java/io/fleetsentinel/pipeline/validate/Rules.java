package io.fleetsentinel.pipeline.validate;

import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.model.DlqRecord.ErrorClass;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/** 필수 필드 누락과 값 범위 오류는 재처리할 때 구별할 수 있도록 따로 분류한다. */
public final class Rules {
    private static final List<String> ORIENTATION_KEYS = List.of("rotation", "q", "orientation");
    private static final Pattern SHA256_HEX = Pattern.compile("[0-9a-fA-F]{64}");
    public static final double QUAT_TOLERANCE = 1e-3;

    private Rules() {}

    public record Violation(ErrorClass reason, String detail) {}

    private static Optional<Violation> missing(String detail) {
        return Optional.of(new Violation(ErrorClass.SCHEMA_VALIDATION_FAILURE, detail));
    }

    private static Optional<Violation> invalid(String detail) {
        return Optional.of(new Violation(ErrorClass.BUSINESS_RULE_FAILURE, detail));
    }

    public static Optional<Violation> checkSignal(VehicleSignal record) {
        if (record.getSceneId().isBlank() || record.getChannel().isBlank()) {
            return missing("missing scene_id or channel");
        }
        Double speed = record.getValuesNumMap().get("vehicle_speed");
        if (speed != null && (!Double.isFinite(speed) || speed < 0)) return invalid("invalid vehicle_speed: " + speed);
        // 채널마다 자세 필드 이름이 다르다. 네 성분이 있는 벡터만 쿼터니언으로 검사한다.
        for (String key : ORIENTATION_KEYS) {
            var vector = record.getValuesVecMap().get(key);
            if (vector == null || vector.getValuesCount() != 4) continue;
            double norm = norm(vector.getValues(0), vector.getValues(1), vector.getValues(2), vector.getValues(3));
            if (!isUnitLength(norm)) {
                return invalid("%s 쿼터니언 |q|=%.6f".formatted(key, norm));
            }
        }
        return Optional.empty();
    }

    public static Optional<Violation> checkPerception(PerceptionObject record) {
        if (record.getSceneId().isBlank() || record.getSampleId().isBlank()
                || record.getTrackId().isBlank() || record.getCategory().isBlank()) {
            return missing("missing object identity or category");
        }
        if (!(record.getSizeW() > 0)) return invalid("size_w <= 0: " + record.getSizeW());
        if (!(record.getSizeL() > 0)) return invalid("size_l <= 0: " + record.getSizeL());
        if (!(record.getSizeH() > 0)) return invalid("size_h <= 0: " + record.getSizeH());
        double norm = norm(record.getRotW(), record.getRotX(), record.getRotY(), record.getRotZ());
        if (!isUnitLength(norm)) {
            return invalid("박스 쿼터니언 |q|=%.6f".formatted(norm));
        }
        return Optional.empty();
    }

    public static Optional<Violation> checkSegment(SegmentRef record) {
        if (record.getSegmentId().isBlank()) return missing("missing segment_id");
        if (record.getSizeBytes() <= 0) return invalid("size_bytes <= 0: " + record.getSizeBytes());
        if (record.getSampleCount() <= 0) return invalid("sample_count <= 0: " + record.getSampleCount());
        if (!SHA256_HEX.matcher(record.getChecksum()).matches()) {
            return invalid("checksum은 16진수 64자여야 한다");
        }
        if (record.getTEnd() < record.getTStart()) return invalid("t_start/t_end 범위가 잘못됐다");
        if (record.getState() != SegmentRef.State.UPLOADED && record.getState() != SegmentRef.State.DROPPED) {
            return invalid("unknown segment state");
        }
        return Optional.empty();
    }

    private static boolean isUnitLength(double norm) {
        return Math.abs(norm - 1.0) <= QUAT_TOLERANCE;
    }

    private static double norm(double w, double x, double y, double z) {
        return Math.sqrt(w * w + x * x + y * y + z * z);
    }
}
