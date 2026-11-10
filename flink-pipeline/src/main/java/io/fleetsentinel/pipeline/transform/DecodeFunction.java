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
import java.util.Optional;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Protobuf 디코드 → 검증 → 좌표 파생.
 *
 * 세 단계를 한 연산자에 둔 이유는 실패 분류가 단계마다 다르기 때문이다. 나누면 각
 * 연산자가 자기 DLQ 경로를 갖게 되고 그게 더 복잡하다.
 *
 *   디코드 실패            → PARSE_FAILURE
 *   필드 누락              → SCHEMA_VALIDATION_FAILURE
 *   물리적으로 불가능한 값 → BUSINESS_RULE_FAILURE
 *
 * 좌표 변환 실패만은 DLQ가 아니다. lat/lon 을 null 로 두고 행은 살린다 — 원본 ENU가
 * 그대로 있어 나중에 다시 파생할 수 있으므로 유실이 아니다.
 *
 * ProcessFunction<Envelope, Decoded> — Envelope 을 받아 Decoded 를 내보낸다.
 */
public class DecodeFunction extends ProcessFunction<Envelope, Decoded> {

    private static final long serialVersionUID = 1L;

    // transient = 직렬화에서 뺀다. 워커로 실어 보낼 수 없는 것들이라 워커에 도착한 뒤
    // open() 에서 만든다.
    private transient Counter parseFailed;
    private transient Counter ruleFailed;
    private transient Counter geoFailed;
    private transient java.util.EnumMap<ErrorClass, Counter> rejected;

    /** 워커에서 이 연산자가 시작될 때 한 번 불린다. 생성자는 제출 쪽에서 도니까 준비는 여기서 한다. */
    @Override
    public void open(OpenContext ctx) {
        var g = getRuntimeContext().getMetricGroup().addGroup("decode");
        parseFailed = g.counter("parse_failed");
        ruleFailed = g.counter("rule_failed");
        // 좌표 변환 실패는 DLQ가 아니라 지표로만 남는다. 행은 살아 있다.
        geoFailed = g.counter("geo_failed");
        rejected = new java.util.EnumMap<>(ErrorClass.class);
        for (ErrorClass reason : ErrorClass.values()) {
            rejected.put(reason, g.addGroup("reason", reason.name()).counter("dlq"));
        }
    }

    /**
     * 레코드 하나마다 불린다. 결과는 return 이 아니라 out.collect 로 내보낸다 —
     * 하나가 들어와 0개(DLQ행)나 1개가 나가기 때문이다.
     */
    @Override
    public void processElement(Envelope env, Context ctx, Collector<Decoded> out) {
        if (env.validationError() != null) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "envelope", env.validationError());
            return;
        }
        // 토픽이 아니라 kind 헤더로 분기한다. 토픽은 하나다(TelemetryPipeline 참조).
        String kind = env.kind();
        if (kind == null) {
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "route", "kind 헤더가 없다");
            return;
        }
        if (!env.protobufTelemetry()) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "format", "expected protobuf-v1 payload");
            return;
        }
        if (env.payload() == null) {
            parseFailed.inc();
            dlq(ctx, env, ErrorClass.PARSE_FAILURE, "decode", "missing payload");
            return;
        }
        try {
            switch (kind) {
                case "RECORD_KIND_SIGNAL" -> handleSignal(env, VehicleSignal.parseFrom(env.payload()), ctx, out);
                case "RECORD_KIND_PERCEPTION" -> handlePerception(env, PerceptionObject.parseFrom(env.payload()), ctx, out);
                case "RECORD_KIND_SEGMENT_REF" -> handleSegment(env, SegmentRef.parseFrom(env.payload()), ctx, out);
                default -> dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "route",
                        "알 수 없는 kind: " + kind);
            }
        } catch (InvalidProtocolBufferException e) {
            parseFailed.inc();
            dlq(ctx, env, ErrorClass.PARSE_FAILURE, "decode", e.toString());
        }
    }

    private void handleSignal(Envelope env, VehicleSignal r, Context ctx, Collector<Decoded> out) {
        if (r.getSceneId().isBlank() || r.getChannel().isBlank()) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "validate-signal", "missing scene_id or channel");
            return;
        }
        Optional<String> bad = Rules.checkSignal(r);
        // 사유가 들어 있으면 검증 실패다.
        if (bad.isPresent()) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.BUSINESS_RULE_FAILURE, "validate-signal", bad.get());
            return;
        }

        // ego_pose 채널만 좌표를 갖는다. 나머지는 lat/lon 이 null 이다.
        Double lat = null;
        Double lon = null;
        double[] ll = deriveFromEgoPose(r);
        if (ll != null) {
            lat = ll[0];
            lon = ll[1];
        }
        out.collect(TelemetryRecordMapper.signal(env, r, lat, lon));
    }

    /** nuScenes ENU or explicitly tagged Webots GNSS; malformed coordinates keep the row. */
    private double[] deriveFromEgoPose(VehicleSignal r) {
        try {
            return SignalPosition.derive(r);
        } catch (RuntimeException e) {
            geoFailed.inc();
            return null;
        }
    }

    private void handlePerception(Envelope env, PerceptionObject r, Context ctx, Collector<Decoded> out) {
        if (r.getSceneId().isBlank() || r.getSampleId().isBlank()
                || r.getTrackId().isBlank() || r.getCategory().isBlank()) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "validate-perception", "missing object identity or category");
            return;
        }
        Optional<String> bad = Rules.checkPerception(r);
        if (bad.isPresent()) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.BUSINESS_RULE_FAILURE, "validate-perception", bad.get());
            return;
        }
        // 박스 좌표는 글로벌 프레임이지만 지역(location)이 레코드에 없다.
        // 신호 스트림과 조인해야 파생할 수 있어 여기서는 null 로 둔다 — 미해결.
        out.collect(TelemetryRecordMapper.perception(env, r, null, null));
    }

    private void handleSegment(Envelope env, SegmentRef r, Context ctx, Collector<Decoded> out) {
        if (r.getSegmentId().isBlank()) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.SCHEMA_VALIDATION_FAILURE, "validate-segment", "missing segment_id");
            return;
        }
        Optional<String> bad = Rules.checkSegment(r);
        if (bad.isPresent()) {
            ruleFailed.inc();
            dlq(ctx, env, ErrorClass.BUSINESS_RULE_FAILURE, "validate-segment", bad.get());
            return;
        }
        out.collect(TelemetryRecordMapper.segment(env, r));
    }

    /** 불량 레코드를 곁가지 출력으로 보낸다. 본류(out.collect)와 타입이 달라 태그로 구분한다. */
    private void dlq(Context ctx, Envelope env, ErrorClass cls, String step, String detail) {
        rejected.get(cls).inc();
        ctx.output(PipelineSupport.DLQ, DlqRecord.of(env, cls, step, detail));
    }

}
