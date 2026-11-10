package io.fleetsentinel.pipeline.validate;

import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import java.util.List;
import java.util.Optional;

/** Validates decoded telemetry before it reaches alerting or storage. */
public final class Rules {
    public static final double QUAT_TOLERANCE = 1e-3;

    private Rules() {}

    public static Optional<String> checkSignal(VehicleSignal record) {
        Double speed = record.getValuesNumMap().get("vehicle_speed");
        if (speed != null && (!Double.isFinite(speed) || speed < 0)) return Optional.of("invalid vehicle_speed: " + speed);
        for (String key : List.of("rotation", "q", "orientation")) {
            var vector = record.getValuesVecMap().get(key);
            if (vector == null || vector.getValuesCount() != 4) continue;
            double norm = norm(vector.getValues(0), vector.getValues(1), vector.getValues(2), vector.getValues(3));
            if (!Double.isFinite(norm) || Math.abs(norm - 1.0) > QUAT_TOLERANCE) {
                return Optional.of("%s 쿼터니언 |q|=%.6f".formatted(key, norm));
            }
        }
        return Optional.empty();
    }

    public static Optional<String> checkPerception(PerceptionObject record) {
        if (!(record.getSizeW() > 0)) return Optional.of("size_w <= 0: " + record.getSizeW());
        if (!(record.getSizeL() > 0)) return Optional.of("size_l <= 0: " + record.getSizeL());
        if (!(record.getSizeH() > 0)) return Optional.of("size_h <= 0: " + record.getSizeH());
        double norm = norm(record.getRotW(), record.getRotX(), record.getRotY(), record.getRotZ());
        if (!Double.isFinite(norm) || Math.abs(norm - 1.0) > QUAT_TOLERANCE) {
            return Optional.of("박스 쿼터니언 |q|=%.6f".formatted(norm));
        }
        return Optional.empty();
    }

    public static Optional<String> checkSegment(SegmentRef record) {
        if (record.getSizeBytes() <= 0) return Optional.of("size_bytes <= 0: " + record.getSizeBytes());
        if (record.getSampleCount() <= 0) return Optional.of("sample_count <= 0: " + record.getSampleCount());
        if (record.getChecksum().length() != 64) return Optional.of("checksum이 sha256 hex 64자가 아니다");
        if (record.getTEnd() < record.getTStart()) return Optional.of("t_start/t_end 범위가 잘못됐다");
        if (record.getState() != SegmentRef.State.UPLOADED && record.getState() != SegmentRef.State.DROPPED) {
            return Optional.of("unknown segment state");
        }
        return Optional.empty();
    }

    private static double norm(double w, double x, double y, double z) {
        return Math.sqrt(w * w + x * x + y * y + z * z);
    }
}
