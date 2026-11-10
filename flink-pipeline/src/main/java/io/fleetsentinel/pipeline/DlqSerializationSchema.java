package io.fleetsentinel.pipeline;

import com.google.protobuf.ByteString;
import io.fleetsentinel.gateway.proto.DlqEnvelope;
import io.fleetsentinel.pipeline.model.DlqRecord;
import org.apache.flink.api.common.serialization.SerializationSchema;

/** Preserves original Kafka bytes and ordered headers, including null values. */
public final class DlqSerializationSchema implements SerializationSchema<DlqRecord> {
    private static final long serialVersionUID = 1L;

    @Override public byte[] serialize(DlqRecord failure) {
        var wire = DlqEnvelope.newBuilder()
                .setErrorClass(DlqEnvelope.ErrorClass.valueOf(failure.errorClass().name()))
                .setErrorDetail(failure.errorDetail())
                .setSourceSubscription(failure.sourceSubscription())
                .setPipelineStep(failure.pipelineStep())
                .setProcessingTime(Math.multiplyExact(failure.processingTime(), 1000L))
                .setAttempt(failure.attempt())
                .setFormatVersion(3);

        if (failure.originalPayload() != null) {
            wire.setOriginalPayload(ByteString.copyFrom(failure.originalPayload()));
        }
        var source = failure.source();
        if (source == null) return wire.build().toByteArray();

        if (source.sourcePartition() != null) wire.setSourcePartition(source.sourcePartition());
        if (source.sourceOffset() != null) wire.setSourceOffset(source.sourceOffset());
        if (source.sourceKey() != null) wire.setSourceKey(ByteString.copyFrom(source.sourceKey()));
        for (var header : source.sourceHeaders()) {
            var field = DlqEnvelope.KafkaHeader.newBuilder().setKey(header.key());
            if (header.value() != null) field.setValue(ByteString.copyFrom(header.value()));
            wire.addSourceHeaders(field);
        }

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
