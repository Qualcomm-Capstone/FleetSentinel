package io.fleetsentinel.pipeline.alert;

import io.fleetsentinel.pipeline.alert.AlertEvent.DecodedPosition;
import io.fleetsentinel.pipeline.alert.AlertEvent.Severity;
import io.fleetsentinel.pipeline.alert.AlertEvent.Type;
import io.fleetsentinel.pipeline.model.Decoded;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** 차량별로 운행 허용 구역(ODD) 이탈, 이탈 지속, 복귀를 판정한다. */
public class OddBoundaryFunction extends KeyedProcessFunction<String, Decoded, AlertEvent> {

    private static final long serialVersionUID = 1L;

    private final Map<String, GeoBounds> boundsByLocation;
    private final long sustainedAfterMs;
    private final long freshForMs;

    // 마지막 유효 위치는 계속 갱신한다. 이탈을 시작한 관측의 식별자는 복귀 전까지 유지한다.
    private transient ValueState<Long> lastReceivedAt;
    private transient ValueState<Long> lastFreshnessMs;
    private transient ValueState<Long> lastEventTime;
    private transient ValueState<String> location;
    private transient ValueState<Double> lastLatitude;
    private transient ValueState<Double> lastLongitude;

    private transient ValueState<Boolean> outside;
    private transient ValueState<Long> pendingTimer;
    private transient ValueState<String> exitBootId;
    private transient ValueState<Long> exitSeq;
    private transient ValueState<Long> exitEventTime;

    private transient AlertMetrics flow;
    private transient Counter missingBounds;
    private transient Counter latePositions;

    public OddBoundaryFunction(Map<String, GeoBounds> boundsByLocation, long sustainedAfterMs) {
        this(boundsByLocation, sustainedAfterMs, 5_000);
    }

    public OddBoundaryFunction(Map<String, GeoBounds> boundsByLocation, long sustainedAfterMs, long freshForMs) {
        if (boundsByLocation == null || boundsByLocation.isEmpty()) {
            throw new IllegalArgumentException("ODD 경계가 비어 있다");
        }
        if (sustainedAfterMs <= 0 || freshForMs <= 0) {
            throw new IllegalArgumentException("ODD 이탈 지속 시간과 위치 유효 시간은 0보다 커야 한다");
        }
        this.boundsByLocation = new LinkedHashMap<>(boundsByLocation);
        this.sustainedAfterMs = sustainedAfterMs;
        this.freshForMs = freshForMs;
    }

    @Override
    public void open(OpenContext openContext) {
        // 기존 체크포인트에서 복구할 수 있도록 상태 이름과 타입을 유지한다.
        lastReceivedAt = state("odd-last-received", Long.class);
        lastFreshnessMs = state("odd-freshness", Long.class);
        lastEventTime = state("odd-last-event-time", Long.class);
        location = state("odd-location", String.class);
        lastLatitude = state("odd-last-lat", Double.class);
        lastLongitude = state("odd-last-lon", Double.class);
        outside = state("odd-outside", Boolean.class);
        pendingTimer = state("odd-timer", Long.class);
        exitBootId = state("odd-exit-boot", String.class);
        exitSeq = state("odd-exit-seq", Long.class);
        exitEventTime = state("odd-exit-time", Long.class);

        var metrics = getRuntimeContext().getMetricGroup();
        var alerts = metrics.addGroup("alerts");
        missingBounds = alerts.counter("odd_missing_bounds");
        latePositions = alerts.counter("odd_late_positions");
        flow = new AlertMetrics(metrics);
    }

    private <T> ValueState<T> state(String name, Class<T> type) {
        return getRuntimeContext().getState(new ValueStateDescriptor<>(name, type));
    }

    @Override
    public void processElement(Decoded value, Context ctx, Collector<AlertEvent> out) throws IOException {
        long now = ctx.timerService().currentProcessingTime();
        long freshnessMs = value.freshnessMs(freshForMs);
        if (flow.skip(value.skipReason(now, freshnessMs))) return;

        String currentLocation = value.signalLocation();
        Double latitude = value.latitude();
        Double longitude = value.longitude();
        GeoBounds bounds = boundsByLocation.get(currentLocation);
        if (bounds == null || latitude == null || longitude == null) {
            missingBounds.inc();
            return;
        }

        // 관측 순서는 차량 시각으로 비교한다. 늦게 온 좌표로 복귀를 판정하거나 유효 시간을 연장하지 않는다.
        long eventTime = value.eventTimeMillis();
        Long previousEventTime = lastEventTime.value();
        if (previousEventTime != null && eventTime <= previousEventTime) {
            latePositions.inc();
            flow.outOfOrder();
            return;
        }

        // 지도나 관측 구간이 바뀌면 첫 위치부터 다시 판정한다. 이전 구역으로의 복귀로 세지 않는다.
        String previousLocation = location.value();
        Long received = lastReceivedAt.value();
        boolean mapChanged = previousLocation != null && !previousLocation.equals(currentLocation);
        if (mapChanged || (received != null && expired(received, now))) {
            clearExcursion(ctx);
            outside.clear();
        }

        lastEventTime.update(eventTime);
        lastReceivedAt.update(now);
        lastFreshnessMs.update(freshnessMs);
        location.update(currentLocation);
        lastLatitude.update(latitude);
        lastLongitude.update(longitude);

        boolean nowOutside = !bounds.contains(latitude, longitude);
        Boolean wasOutside = outside.value();
        // 같은 쪽에서 반복 수신해도 이탈 타이머의 시작 시각은 바꾸지 않는다.
        if (wasOutside != null && wasOutside == nowOutside) return;
        outside.update(nowOutside);
        if (wasOutside == null && !nowOutside) return;

        var position = new DecodedPosition(value.vehicleId(), value.bootId(), value.seq(),
                eventTime, currentLocation, latitude, longitude);
        if (nowOutside) {
            beginExcursion(position, ctx, now);
            String message = wasOutside == null ? "첫 위치가 ODD 경계 밖에서 관측됐다" : "차량이 ODD 경계를 벗어났다";
            emit(Type.ODD_EXITED, Severity.WARNING, position, now, message, out);
        } else {
            clearExcursion(ctx);
            emit(Type.ODD_RETURNED, Severity.INFO, position, now, "차량이 ODD 경계 안으로 복귀했다", out);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<AlertEvent> out) throws IOException {
        Long expected = pendingTimer.value();
        if (expected == null || expected != timestamp || !Boolean.TRUE.equals(outside.value())) return;
        pendingTimer.clear();

        // 타이머가 늦게 실행될 수 있으므로 실제 처리 시각에 위치가 여전히 유효해야 한다.
        Long received = lastReceivedAt.value();
        if (received == null || expired(received, ctx.timerService().currentProcessingTime())) return;

        // 최초 이탈의 식별자와 관측 시각에 가장 최근의 유효 좌표를 붙인다.
        String currentLocation = location.value();
        Double latitude = lastLatitude.value();
        Double longitude = lastLongitude.value();
        String bootId = exitBootId.value();
        Long seq = exitSeq.value();
        Long eventTime = exitEventTime.value();
        if (currentLocation == null || latitude == null || longitude == null
                || bootId == null || seq == null || eventTime == null) return;

        var position = new DecodedPosition(ctx.getCurrentKey(), bootId, seq, eventTime,
                currentLocation, latitude, longitude);
        emit(Type.ODD_SUSTAINED, Severity.CRITICAL, position, timestamp,
                "ODD 이탈 상태가 %d초 이상 이어졌다".formatted(sustainedAfterMs / 1000), out);
    }

    private boolean expired(long received, long now) throws IOException {
        Long freshness = lastFreshnessMs.value();
        return now - received >= (freshness == null ? freshForMs : freshness);
    }

    private void beginExcursion(DecodedPosition position, Context ctx, long now) throws IOException {
        long timer = now + sustainedAfterMs;
        ctx.timerService().registerProcessingTimeTimer(timer);
        pendingTimer.update(timer);
        exitBootId.update(position.bootId());
        exitSeq.update(position.seq());
        exitEventTime.update(position.eventTimeMs());
    }

    private void clearExcursion(Context ctx) throws IOException {
        Long timer = pendingTimer.value();
        if (timer != null) ctx.timerService().deleteProcessingTimeTimer(timer);
        pendingTimer.clear();
        exitBootId.clear();
        exitSeq.clear();
        exitEventTime.clear();
    }

    private void emit(Type type, Severity severity, DecodedPosition position, long detectedAt,
                      String message, Collector<AlertEvent> out) {
        out.collect(AlertEvent.odd(type, severity, position, detectedAt, message));
        flow.transition(type);
    }
}
