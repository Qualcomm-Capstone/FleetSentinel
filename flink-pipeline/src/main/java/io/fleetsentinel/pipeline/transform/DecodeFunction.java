package io.fleetsentinel.pipeline.transform;

import com.google.protobuf.InvalidProtocolBufferException;
import io.fleetsentinel.gateway.proto.PerceptionObject;
import io.fleetsentinel.gateway.proto.SegmentRef;
import io.fleetsentinel.gateway.proto.VehicleSignal;
import io.fleetsentinel.pipeline.PipelineSupport;
import io.fleetsentinel.pipeline.geo.SignalPosition;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.DlqRecord;
import io.fleetsentinel.pipeline.model.DlqRecord.ErrorClass;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.source.TelemetryRecordMapper;
import io.fleetsentinel.pipeline.validate.Rules;
import java.util.EnumMap;
import java.util.Optional;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

/** 검증을 통과한 레코드만 다음 단계로 보내고, 실패한 원본은 사유와 함께 DLQ로 분리한다. */
public class DecodeFunction extends ProcessFunction<Envelope, Decoded> {
    private static final long serialVersionUID = 1L;

    // 카운터는 각 워커의 런타임에 연결되므로 open에서 등록한다.
    private transient Counter parseFailed;
    private transient Counter ruleFailed;
    private transient Counter geoFailed;
    private transient EnumMap<ErrorClass, Counter> rejected;

    @Override
    public void open(OpenContext ctx) {
        var metrics = getRuntimeContext().getMetricGroup().addGroup("decode");
        parseFailed = metrics.counter("parse_failed");
        ruleFailed = metrics.counter("rule_failed");
        geoFailed = metrics.counter("geo_failed");
        rejected = new EnumMap<>(ErrorClass.class);
        for (ErrorClass reason : ErrorClass.values()) {
            rejected.put(reason, metrics.addGroup("reason", reason.name()).counter("dlq"));
        }
    }

    @Override
    public void processElement(Envelope env, Context ctx, Collector<Decoded> out) {
        // 유효하지 않은 헤더는 본문을 열지 않고 격리한다. 수정한 레코드가 같은 seq로 재전송될 수 있다.
        if (env.validationError() != null) {
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "envelope", env.validationError());
            return;
        }
        if (env.kind() == null) {
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "route", "kind 헤더가 없다");
            return;
        }
        if (!env.protobufTelemetry()) {
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "format", "expected protobuf-v1 payload");
            return;
        }
        byte[] payload = env.payload();
        if (payload == null) {
            dlq(ctx, env, ErrorClass.PARSE_FAILURE, "decode", "missing payload");
            return;
        }

        // 한 토픽에 세 종류의 Protobuf가 섞여 있어 kind로 파서를 선택한다.
        try {
            switch (env.kind()) {
                case Envelope.SIGNAL_KIND -> handleSignal(env, VehicleSignal.parseFrom(payload), ctx, out);
                case Envelope.PERCEPTION_KIND -> handlePerception(env, PerceptionObject.parseFrom(payload), ctx, out);
                case Envelope.SEGMENT_KIND -> handleSegment(env, SegmentRef.parseFrom(payload), ctx, out);
                default -> dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "route", "알 수 없는 kind: " + env.kind());
            }
        } catch (InvalidProtocolBufferException e) {
            dlq(ctx, env, ErrorClass.PARSE_FAILURE, "decode", e.toString());
        }
    }

    private void handleSignal(Envelope env, VehicleSignal signal, Context ctx, Collector<Decoded> out) {
        if (rejectedByRules(ctx, env, "validate-signal", Rules.checkSignal(signal))) return;

        double[] position = derivePosition(signal);
        Double latitude = position == null ? null : position[0];
        Double longitude = position == null ? null : position[1];
        out.collect(TelemetryRecordMapper.signal(env, signal, latitude, longitude));
    }

    private double[] derivePosition(VehicleSignal signal) {
        try {
            return SignalPosition.derive(signal);
        } catch (IllegalArgumentException invalidCoordinate) {
            // 원본 위치 값으로 다시 변환할 수 있으므로 신호를 보존하고 위경도만 비운다.
            geoFailed.inc();
            return null;
        }
    }

    private void handlePerception(Envelope env, PerceptionObject object, Context ctx, Collector<Decoded> out) {
        if (rejectedByRules(ctx, env, "validate-perception", Rules.checkPerception(object))) return;

        // 객체에는 지도의 원점이 없어 박스 중심만으로 위경도를 계산할 수 없다.
        out.collect(TelemetryRecordMapper.perception(env, object, null, null));
    }

    private void handleSegment(Envelope env, SegmentRef segment, Context ctx, Collector<Decoded> out) {
        if (rejectedByRules(ctx, env, "validate-segment", Rules.checkSegment(segment))) return;
        out.collect(TelemetryRecordMapper.segment(env, segment));
    }

    private boolean rejectedByRules(Context ctx, Envelope env, String step, Optional<Rules.Violation> violation) {
        if (violation.isEmpty()) return false;
        var failure = violation.get();
        dlq(ctx, env, failure.reason(), step, failure.detail());
        return true;
    }

    private void dlq(Context ctx, Envelope env, ErrorClass reason, String step, String detail) {
        if (reason == ErrorClass.PARSE_FAILURE) parseFailed.inc();
        else ruleFailed.inc();
        rejected.get(reason).inc();
        ctx.output(PipelineSupport.DLQ, DlqRecord.of(env, reason, step, detail));
    }
}
