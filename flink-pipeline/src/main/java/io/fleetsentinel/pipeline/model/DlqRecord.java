package io.fleetsentinel.pipeline.model;

import java.io.Serializable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NonNull;
import lombok.experimental.Accessors;

/** DLQ에 보낼 원본 레코드와 실패한 처리 단계. */
@Getter
@Accessors(fluent = true)
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public final class DlqRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    // 직렬화할 때 Protobuf DlqEnvelope.ErrorClass와 이름으로 대응한다.
    public enum ErrorClass {
        PARSE_FAILURE,
        SCHEMA_VALIDATION_FAILURE,
        BUSINESS_RULE_FAILURE,
        SINK_WRITE_FAILURE
    }

    @NonNull
    private final Envelope source;
    private final ErrorClass errorClass;
    private final String pipelineStep;
    private final String errorDetail;
    private final long processingTime;

    public static DlqRecord of(Envelope env, ErrorClass cls, String step, String detail) {
        return new DlqRecord(env, cls, step, detail, System.currentTimeMillis());
    }
}
