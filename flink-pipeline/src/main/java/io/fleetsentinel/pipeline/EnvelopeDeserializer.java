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

/**
 * Kafka 레코드를 Envelope 으로 감싼다. 페이로드는 아직 열지 않는다.
 *
 * 저장 잡은 잘못된 헤더도 원본과 Kafka 위치를 보존해 DLQ로 보낸다.
 * 경보 잡은 실시간 신호만 골라 헤더 복사와 Protobuf 파싱 비용을 줄인다.
 */
@Slf4j
public class EnvelopeDeserializer implements KafkaRecordDeserializationSchema<Envelope> {

    private static final long serialVersionUID = 1L;
    private static final byte[] SIGNAL = "RECORD_KIND_SIGNAL".getBytes(UTF_8);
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
        // 기존 gRPC 게이트웨이는 stream_id 없이 신호를 보낸다.
        return stream == null || Arrays.equals(stream.value(), STATUS) || Arrays.equals(stream.value(), EVENT);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Envelope> out) {
        if (alertsOnly && !isLiveSignal(record.headers())) return;

        Envelope envelope;
        try {
            envelope = Envelope.of(record);
        } catch (IllegalArgumentException e) {
            log.warn("전송 헤더 검증 실패, DLQ로 격리: topic={} offset={} ({})",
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
