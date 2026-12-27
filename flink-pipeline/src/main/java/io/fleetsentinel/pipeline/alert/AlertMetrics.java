package io.fleetsentinel.pipeline.alert;

import io.fleetsentinel.pipeline.model.Decoded;
import java.util.EnumMap;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;

final class AlertMetrics {
    private final EnumMap<AlertEvent.Type, Counter> transitions = new EnumMap<>(AlertEvent.Type.class);
    private final EnumMap<Decoded.SkipReason, Counter> skipped = new EnumMap<>(Decoded.SkipReason.class);

    AlertMetrics(MetricGroup parent) {
        // 차량 ID 대신 경보 종류와 제외 사유별로 집계해 차량 수가 늘어도 지표 개수는 일정하다.
        var group = parent.addGroup("flow");
        for (var type : AlertEvent.Type.values()) {
            transitions.put(type, group.addGroup("type", type.name()).counter("transitions"));
        }
        for (var reason : Decoded.SkipReason.values()) {
            skipped.put(reason, group.addGroup("reason", reason.name()).counter("skipped"));
        }
    }

    boolean skip(Decoded.SkipReason reason) {
        if (reason == null) return false;
        skipped.get(reason).inc();
        return true;
    }

    void outOfOrder() { skipped.get(Decoded.SkipReason.out_of_order).inc(); }
    void transition(AlertEvent.Type type) { transitions.get(type).inc(); }
}
