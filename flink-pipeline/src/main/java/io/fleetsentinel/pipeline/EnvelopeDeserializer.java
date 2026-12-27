package io.fleetsentinel.pipeline;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fleetsentinel.pipeline.model.Envelope;
import java.util.Arrays;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;

/** Kafka 헤더를 확인하고 본문은 디코드 단계까지 원본 바이트로 유지한다. */
@Slf4j
public class EnvelopeDeserializer implements KafkaRecordDeserializationSchema<Envelope> {

    private static final long serialVersionUID = 1L;
    private static final byte[] SIGNAL = Envelope.SIGNAL_KIND.getBytes(UTF_8);
    private static final byte[] STATUS = "status".getBytes(UTF_8);
    private static final byte[] EVENT = "event".getBytes(UTF_8);
    private final boolean alertsOnly;

    public EnvelopeDeserializer() {
        this(false);
    }

    private EnvelopeDeserializer(boolean alertsOnly) {
        this.alertsOnly = alertsOnly;
    }

    static EnvelopeDeserializer forAlerts() {
        return new EnvelopeDeserializer(true);
    }

    private static boolean isLiveSignal(Headers headers) {
        var kind = headers.lastHeader("kind");
        if (kind == null || !Arrays.equals(kind.value(), SIGNAL)) return false;
        var stream = headers.lastHeader("stream_id");
        // 이전에 저장된 신호는 stream_id 헤더가 없을 수 있다.
        return stream == null || Arrays.equals(stream.value(), STATUS) || Arrays.equals(stream.value(), EVENT);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Envelope> out) {
        // 경보 잡은 실시간 신호만 복사한다. 저장 잡은 헤더가 잘못된 레코드도 DLQ에 남겨야 한다.
        if (alertsOnly && !isLiveSignal(record.headers())) return;

        Envelope envelope;
        try {
            envelope = Envelope.of(record);
        } catch (IllegalArgumentException e) {
            log.warn("전송 헤더 검증 실패: topic={} offset={} ({})",
                    record.topic(), record.offset(), e.getMessage());
            envelope = Envelope.invalid(record, e.getMessage());
        }
        out.collect(envelope);
    }

    @Override
    public TypeInformation<Envelope> getProducedType() {
        return TypeInformation.of(Envelope.class);
    }
}
