package io.fleetsentinel.pipeline.alert;

import io.fleetsentinel.pipeline.alert.AlertEvent.Severity;
import io.fleetsentinel.pipeline.alert.AlertEvent.Type;
import io.fleetsentinel.pipeline.model.Decoded;
import java.io.IOException;
import java.io.Serializable;
import java.util.Objects;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** 차량별로 비계획 정지, 필수 센서 오류, 상태 미수신을 판정한다. */
public final class VehicleMonitorFunction extends KeyedProcessFunction<String, Decoded, AlertEvent> {
    private static final double STOP_SPEED_MPS = 0.1;
    private final long stopAfterMs;
    private final long staleAfterMs;
    private transient ValueState<State> state;
    private transient AlertMetrics flow;
    private transient Counter invalid;
    private transient Counter late;
    private transient Counter emitted;

    public VehicleMonitorFunction(long stopAfterMs, long staleAfterMs) {
        if (stopAfterMs <= 0 || staleAfterMs <= 0) {
            throw new IllegalArgumentException("정지·미수신 판정 시간은 0보다 커야 한다");
        }
        this.stopAfterMs = stopAfterMs;
        this.staleAfterMs = staleAfterMs;
    }

    // 체크포인트에 저장되는 Flink POJO다. boot는 전송 식별자, sourceBoot는 원본 관측의 세션이다.
    public static class State implements Serializable {
        public String boot;
        public String sourceBoot;
        public String mission;
        public long seq;
        public long eventTime;
        public long deadline;
        public long freshnessMs;
        public Long stoppedSince;
        public boolean stopAlert;
        public Boolean healthy;
        public boolean stale;
        public State() {}
    }

    @Override
    public void open(OpenContext context) {
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("vehicle-monitor-v1", State.class));
        var metrics = getRuntimeContext().getMetricGroup().addGroup("vehicle_monitor");
        flow = new AlertMetrics(getRuntimeContext().getMetricGroup());
        invalid = metrics.counter("invalid");
        late = metrics.counter("late");
        emitted = metrics.counter("alerts");
    }

    @Override
    public void processElement(Decoded value, Context ctx, Collector<AlertEvent> out) throws IOException {
        if (!value.isVehicleMonitor()) return;
        long now = ctx.timerService().currentProcessingTime();
        // 오래된 재전송이 미수신 경보를 해제하지 않도록 관측 만료와 수신 기한에 같은 기준을 쓴다.
        long freshnessMs = value.freshnessMs(staleAfterMs);
        if (flow.skip(value.skipReason(now, freshnessMs))) return;

        // 같은 시점의 값이 모두 있어야 한다. 누락되거나 잘못된 관측은 미수신 기한도 연장하지 않는다.
        Double speed = value.signalNumber("speed_mps");
        Double active = value.signalNumber("mission_active");
        Double planned = value.signalNumber("planned_stop");
        Double health = value.signalNumber("sensor_healthy");
        String mission = value.signalString("mission_id");
        long eventTime = value.eventTimeMillis();
        if (speed == null || !Double.isFinite(speed) || speed < 0 || !isFlag(active)
                || !isFlag(planned) || !isFlag(health) || mission == null || mission.isBlank() || eventTime <= 0) {
            invalid.inc();
            return;
        }

        // 새 세션의 UUID만으로는 관측 순서를 알 수 없다. 과거 상태가 현재 경보를 해제하지 못하게 한다.
        State current = state.value();
        if (current == null) current = new State();
        if (eventTime <= current.eventTime) {
            late.inc();
            flow.outOfOrder();
            return;
        }

        // 여러 건이 한꺼번에 도착해도 차량 시각에 긴 공백이 있으면 정지 시간을 이어서 세지 않는다.
        boolean resetStop = current.stale
                || eventTime - current.eventTime > current.freshnessMs
                || !Objects.equals(current.sourceBoot, value.sourceBootId())
                || !mission.equals(current.mission);
        current.boot = value.bootId();
        current.sourceBoot = value.sourceBootId();
        current.seq = value.seq();
        current.eventTime = eventTime;
        current.mission = mission;

        String vehicle = ctx.getCurrentKey();
        if (current.stale) {
            current.stale = false;
            emit(current, vehicle, Type.TELEMETRY_RECOVERED, Severity.INFO, now, "유효한 차량 상태 수신 재개", out);
        }
        boolean stopped = active == 1 && planned == 0 && speed <= STOP_SPEED_MPS;
        if (resetStop || !stopped) {
            String reason = resetStop ? "관측 연속성 또는 임무 변경으로 정지 판정 종료" : "비계획 정지 조건 해소";
            clearStop(current, vehicle, now, reason, out);
        }
        // 연속성이 끊긴 직후에도 이번 관측이 새 정지 구간의 시작일 수 있다.
        if (stopped) observeStop(current, vehicle, now, out);
        observeHealth(current, vehicle, health == 1, now, out);

        // 차량에서 다음 신호가 오지 않아도 동작하도록 미수신 타이머는 서버 처리 시각에 맞춘다.
        if (current.deadline > 0) ctx.timerService().deleteProcessingTimeTimer(current.deadline);
        current.freshnessMs = freshnessMs;
        current.deadline = now + freshnessMs;
        ctx.timerService().registerProcessingTimeTimer(current.deadline);
        state.update(current);
    }

    private void observeStop(State current, String vehicle, long now, Collector<AlertEvent> out) {
        if (current.stoppedSince == null) current.stoppedSince = current.eventTime;
        if (current.stopAlert || current.eventTime - current.stoppedSince < stopAfterMs) return;

        current.stopAlert = true;
        emit(current, vehicle, Type.UNPLANNED_STOP, Severity.WARNING, now,
                "활성 임무 중 비계획 정지 관측이 " + stopAfterMs / 1000 + "초 이상 이어짐", out);
    }

    private void clearStop(State current, String vehicle, long now, String reason, Collector<AlertEvent> out) {
        current.stoppedSince = null;
        if (!current.stopAlert) return;
        current.stopAlert = false;
        emit(current, vehicle, Type.STOP_CLEARED, Severity.INFO, now, reason, out);
    }

    private void observeHealth(State current, String vehicle, boolean healthy, long now, Collector<AlertEvent> out) {
        // 첫 관측의 오류는 알리되 복구는 이전에 오류를 확인한 경우에만 알린다.
        boolean wasFaulty = Boolean.FALSE.equals(current.healthy);
        if (!healthy && !wasFaulty) {
            emit(current, vehicle, Type.SENSOR_FAULT, Severity.CRITICAL, now, "필수 센서 오류 보고", out);
        } else if (healthy && wasFaulty) {
            emit(current, vehicle, Type.SENSOR_RECOVERED, Severity.INFO, now, "필수 센서 정상 복귀 보고", out);
        }
        current.healthy = healthy;
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<AlertEvent> out) throws IOException {
        State current = state.value();
        if (current == null || current.deadline != timestamp || current.stale) return;

        current.stale = true;
        String vehicle = ctx.getCurrentKey();
        clearStop(current, vehicle, timestamp, "정보 미수신으로 정지 판정 종료; 운행 재개를 뜻하지 않음", out);
        emit(current, vehicle, Type.TELEMETRY_STALE, Severity.WARNING, timestamp,
                "유효한 차량 상태 미수신; 현재 상태 확인 필요", out);
        state.update(current);
    }

    private void emit(State current, String vehicle, Type type, Severity severity,
                      long detected, String message, Collector<AlertEvent> out) {
        // 타이머 경보에도 마지막 유효 관측의 시각과 순번을 남겨 재처리 시 같은 사건을 식별한다.
        out.collect(new AlertEvent(vehicle + ":" + current.boot + ":" + type + ":" + current.seq,
                type, severity, vehicle, current.boot, current.seq, current.eventTime, detected,
                null, null, null, message));
        emitted.inc();
        flow.transition(type);
    }

    private static boolean isFlag(Double value) {
        return value != null && (value == 0 || value == 1);
    }
}
