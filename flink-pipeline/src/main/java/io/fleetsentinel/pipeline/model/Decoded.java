package io.fleetsentinel.pipeline.model;

import java.io.Serializable;
import lombok.Getter;
import lombok.experimental.Accessors;

/** 인증된 전송 식별자와 검증된 페이로드. 탐지와 저장에서 함께 사용한다. */
@Getter
@Accessors(fluent = true)
public final class Decoded implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final long MAX_FUTURE_SKEW_MS = 5_000;
    public enum Kind { SIGNAL, PERCEPTION, SEGMENT }

    private final String vehicleId;
    private final String bootId;
    private final String sourceBootId;
    private final long seq;
    private final String streamId;
    private final long reportIntervalMs;
    private final TelemetryData data;
    private final boolean serverClipReference;

    public Decoded(Envelope envelope, TelemetryData data) {
        this.vehicleId = envelope.vehicleId();
        this.bootId = envelope.bootId();
        this.sourceBootId = envelope.sourceBootId();
        this.seq = envelope.seq();
        this.streamId = envelope.streamId();
        this.reportIntervalMs = envelope.reportIntervalMs();
        this.data = data;
        this.serverClipReference = envelope.serverClipReference();
    }

    public boolean mqtt() { return streamId != null && !"legacy".equals(streamId); }

    // MQTT의 seq는 기록 세대와 스트림 안에서만 고유하다. 기존 저장 데이터는 차량 키를 그대로 쓴다.
    public String dedupKey() {
        return mqtt() ? vehicleId + "\u0000" + bootId + "\u0000" + streamId : vehicleId;
    }

    public Kind kind() { return data.kind(); }
    public String sourceBootId() { return sourceBootId == null ? bootId : sourceBootId; }
    public Double latitude() { return data.latitude(); }
    public Double longitude() { return data.longitude(); }

    public long eventTimeMillis() {
        if (data.eventTime() == null) throw new IllegalStateException("event time이 없다: " + kind());
        return data.eventTime().toEpochMilli();
    }

    public long freshnessMs(long minimumMs) {
        // 저빈도 차량은 다음 세 번의 보고 기회가 지날 때까지 기다린다.
        return Math.max(minimumMs, reportIntervalMs * 3);
    }

    public enum SkipReason { history, expired, future, out_of_order }

    public SkipReason skipReason(long nowMs, long freshnessMs) {
        if ("history".equals(streamId)) return SkipReason.history;
        if (!mqtt()) return null;
        long age = nowMs - eventTimeMillis();
        // 차량 시계가 서버보다 앞설 때 허용하는 오차는 보고 주기와 무관하다.
        if (age < -MAX_FUTURE_SKEW_MS) return SkipReason.future;
        return age >= freshnessMs ? SkipReason.expired : null;
    }

    public boolean isVehicleMonitor() {
        return data instanceof TelemetryData.Signal signal && "fleet_status".equals(signal.channel());
    }

    public Double signalNumber(String name) {
        return data instanceof TelemetryData.Signal signal ? signal.numbers().get(name) : null;
    }

    public String signalString(String name) {
        return data instanceof TelemetryData.Signal signal ? signal.strings().get(name) : null;
    }

    public String signalLocation() {
        return signalString("location");
    }
}
