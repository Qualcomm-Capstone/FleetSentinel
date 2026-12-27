package io.fleetsentinel.pipeline.model;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.experimental.Accessors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;

/** Protobuf를 열기 전에 확인한 전송 식별자와 DLQ 재처리에 필요한 Kafka 원본. */
@Getter
@Accessors(fluent = true)
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class Envelope implements Serializable {
    private static final long serialVersionUID = 1L;
    public static final String SIGNAL_KIND = "RECORD_KIND_SIGNAL";
    public static final String PERCEPTION_KIND = "RECORD_KIND_PERCEPTION";
    public static final String SEGMENT_KIND = "RECORD_KIND_SEGMENT_REF";
    private static final Set<String> STREAMS = Set.of("status", "event", "history");
    private static final byte[] PROTOBUF = "protobuf-v1".getBytes(UTF_8);
    private static final byte[] CLIP_UPLOAD = "clip-upload".getBytes(UTF_8);

    private final String vehicleId;
    private final String bootId;
    private final long seq;
    private final String kind;
    private final byte[] payload;
    private final String topic;
    private final String streamId;
    private final long reportIntervalMs;
    private final String sourceBootId;
    private final boolean protobufTelemetry;
    private final boolean serverClipReference;
    private Integer sourcePartition;
    private Long sourceOffset;
    private byte[] sourceKey;
    private List<HeaderValue> sourceHeaders = new ArrayList<>();
    private String validationError;

    @Getter
    @Accessors(fluent = true)
    @RequiredArgsConstructor
    public static final class HeaderValue implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String key;
        private final byte[] value;
    }

    public Envelope(String vehicleId, String bootId, long seq, String kind, byte[] payload, String topic) {
        this(vehicleId, bootId, seq, kind, payload, topic, "legacy", 0, bootId, false, false);
    }

    public static Envelope of(ConsumerRecord<byte[], byte[]> record) {
        var headers = record.headers();
        String vehicleId = header(headers, "vehicle_id");
        String bootId = header(headers, "boot_id");
        String seqRaw = header(headers, "seq");
        if (vehicleId == null || vehicleId.isBlank() || bootId == null || bootId.isBlank() || seqRaw == null) {
            throw new IllegalArgumentException(
                    "전송 헤더가 빠졌다: vehicle_id/boot_id/seq (topic=" + record.topic() + ")");
        }

        // 수집 서버가 차량별로 파티션을 정하므로 키와 헤더가 다르면 같은 차량의 순서를 보장할 수 없다.
        String key = record.key() == null ? null : new String(record.key(), UTF_8);
        if (key != null && !key.equals(vehicleId)) {
            throw new IllegalArgumentException("파티션 키와 vehicle_id 헤더가 다르다: key=" + key + " header=" + vehicleId);
        }

        String stream = header(headers, "stream_id");
        String sourceBoot = stream == null ? bootId : header(headers, "source_boot_id");
        long interval = stream == null ? 0 : reportInterval(headers, stream, sourceBoot);
        long seq = Long.parseLong(seqRaw);
        if (seq < 0) throw new IllegalArgumentException("negative sequence");

        String kind = header(headers, "kind");
        // 이후 디코드와 중복 제거는 여기서 판정한 값만 사용한다. 원본 헤더는 DLQ용으로 남긴다.
        boolean clip = validateProducer(headers, kind, bootId, seq, stream);
        boolean protobuf = validateFormat(headers, kind);
        return new Envelope(vehicleId, bootId, seq, kind, record.value(), record.topic(),
                stream == null ? "legacy" : stream, interval, sourceBoot, protobuf, clip).withSource(record);
    }

    private static long reportInterval(Headers headers, String stream, String sourceBoot) {
        // MQTT는 스트림마다 boot_id가 달라진다. 실제 차량 재시작은 source_boot_id로 판단한다.
        if (sourceBoot == null || sourceBoot.isBlank()) throw new IllegalArgumentException("MQTT source_boot_id is required");
        if (!STREAMS.contains(stream)) throw new IllegalArgumentException("unknown stream_id");

        long interval = Long.parseLong(header(headers, "report_interval_ms"));
        if (interval < 100 || interval > 60_000) throw new IllegalArgumentException("invalid report interval");
        return interval;
    }

    private static boolean validateProducer(Headers headers, String kind, String bootId, long seq, String stream) {
        byte[] origin = singleHeader(headers, "producer_origin");
        if (origin == null) return false;
        // 서버가 생성한 클립 참조만 차량의 시퀀스 중복 제거를 건너뛴다.
        boolean clip = Arrays.equals(origin, CLIP_UPLOAD) && SEGMENT_KIND.equals(kind) && bootId.startsWith("clip-")
                && seq == 0 && stream == null;
        if (!clip) throw new IllegalArgumentException("invalid server clip reference identity");
        return true;
    }

    private static boolean validateFormat(Headers headers, String kind) {
        // 형식이 누락된 경우에는 디코더의 format 단계에서 전송 식별자와 함께 격리한다.
        byte[] format = singleHeader(headers, "payload_format");
        if (format == null) return false;
        boolean knownKind = SIGNAL_KIND.equals(kind) || PERCEPTION_KIND.equals(kind) || SEGMENT_KIND.equals(kind);
        if (!Arrays.equals(format, PROTOBUF) || !knownKind) {
            throw new IllegalArgumentException("invalid payload format for record kind");
        }
        return true;
    }

    private static byte[] singleHeader(Headers headers, String key) {
        // 발행 주체와 본문 형식은 헤더가 아예 없을 때만 생략으로 본다. null이나 중복은 격리한다.
        var matches = headers.headers(key).iterator();
        if (!matches.hasNext()) return null;
        byte[] value = matches.next().value();
        if (value == null || matches.hasNext()) {
            throw new IllegalArgumentException("ambiguous " + key.replace('_', ' '));
        }
        return value;
    }

    /** 헤더 검증에 실패한 레코드는 식별자를 비우고 원본만 DLQ에 전달한다. */
    public static Envelope invalid(ConsumerRecord<byte[], byte[]> record, String reason) {
        var env = new Envelope(null, null, -1, null, record.value(), record.topic(), "invalid", 0, null, false, false);
        env.validationError = reason;
        return env.withSource(record);
    }

    private Envelope withSource(ConsumerRecord<byte[], byte[]> record) {
        sourcePartition = record.partition();
        sourceOffset = record.offset();
        sourceKey = record.key() == null ? null : record.key().clone();
        // 같은 이름의 Kafka 헤더가 여러 번 올 수 있으므로 순서와 null 값을 그대로 복사한다.
        for (var h : record.headers()) {
            sourceHeaders.add(new HeaderValue(h.key(), h.value() == null ? null : h.value().clone()));
        }
        return this;
    }

    private static String header(Headers headers, String key) {
        var header = headers.lastHeader(key);
        return header == null || header.value() == null ? null : new String(header.value(), UTF_8);
    }

    @Override
    public String toString() {
        return "Envelope[%s/%s/%d %s %dB]".formatted(vehicleId, bootId, seq, kind,
                payload == null ? 0 : payload.length);
    }
}
