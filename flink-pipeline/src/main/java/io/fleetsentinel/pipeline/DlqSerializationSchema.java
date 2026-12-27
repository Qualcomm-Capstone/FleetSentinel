package io.fleetsentinel.pipeline;

import com.google.protobuf.ByteString;
import io.fleetsentinel.gateway.proto.DlqEnvelope;
import io.fleetsentinel.pipeline.model.DlqRecord;
import org.apache.flink.api.common.serialization.SerializationSchema;

/** 재처리에 필요한 Kafka 원본과 실패 정보를 DlqEnvelope 형식으로 직렬화한다. */
public final class DlqSerializationSchema implements SerializationSchema<DlqRecord> {
    private static final long serialVersionUID = 1L;

    @Override
    public byte[] serialize(DlqRecord failure) {
        var source = failure.source();
        var wire = DlqEnvelope.newBuilder()
                .setErrorClass(DlqEnvelope.ErrorClass.valueOf(failure.errorClass().name()))
                .setErrorDetail(failure.errorDetail())
                .setSourceSubscription(source.topic())
                .setPipelineStep(failure.pipelineStep())
                // Flink 처리 시각은 밀리초, DLQ 계약은 마이크로초 단위다.
                .setProcessingTime(Math.multiplyExact(failure.processingTime(), 1000L))
                .setAttempt(1)
                .setFormatVersion(3);

        if (source.payload() != null) wire.setOriginalPayload(ByteString.copyFrom(source.payload()));
        if (source.sourcePartition() != null) wire.setSourcePartition(source.sourcePartition());
        if (source.sourceOffset() != null) wire.setSourceOffset(source.sourceOffset());
        if (source.sourceKey() != null) wire.setSourceKey(ByteString.copyFrom(source.sourceKey()));
        // 중복 헤더는 순서를 유지하고, null과 길이 0인 바이트 배열은 구분한다.
        for (var header : source.sourceHeaders()) {
            var field = DlqEnvelope.KafkaHeader.newBuilder().setKey(header.key());
            if (header.value() != null) field.setValue(ByteString.copyFrom(header.value()));
            wire.addSourceHeaders(field);
        }

        // 전송 헤더를 신뢰할 수 없으면 차량 ID와 시퀀스는 원본 헤더에만 남긴다.
        if (source.validationError() == null) {
            if (source.vehicleId() != null) wire.setVehicleId(source.vehicleId());
            if (source.bootId() != null) wire.setBootId(source.bootId());
            if (source.sourceBootId() != null) wire.setSourceBootId(source.sourceBootId());
            if (source.kind() != null) wire.setKind(source.kind());
            wire.setSeq(source.seq()).setStreamId(source.streamId())
                    .setReportIntervalMs(source.reportIntervalMs());
        }
        return wire.build().toByteArray();
    }
}
