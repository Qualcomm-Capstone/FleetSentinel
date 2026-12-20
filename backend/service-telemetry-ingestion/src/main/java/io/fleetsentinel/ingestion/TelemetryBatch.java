package io.fleetsentinel.ingestion;

import com.google.protobuf.InvalidProtocolBufferException;
import io.fleetsentinel.gateway.proto.MqttTelemetryBatch;
import io.fleetsentinel.gateway.proto.MqttTelemetryRecord;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.ProducerRecord;

import static java.nio.charset.StandardCharsets.UTF_8;

/** The digest covers the received wire bytes, including unknown fields and original map order. */
record TelemetryBatch(String id, MqttTelemetryBatch data, String boot) {
    static final int MAX_BYTES = 65536;
    private static final byte[] MAGIC = {'F','S','M','Q',3};
    private static final int OFFSET = MAGIC.length + 32;
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,80}");
    private static final Set<String> STREAMS = Set.of("event", "status", "history");

    static TelemetryBatch parse(String topic, byte[] wire) throws InvalidProtocolBufferException {
        require(wire.length > OFFSET && wire.length <= MAX_BYTES && Arrays.equals(
                MAGIC, 0, MAGIC.length, wire, 0, MAGIC.length));
        var digest = hash("SHA-256");
        digest.update(MAGIC);
        digest.update(wire, OFFSET, wire.length - OFFSET);
        byte[] id = digest.digest();
        require(Arrays.equals(id, 0, 32, wire, MAGIC.length, OFFSET));
        var data = MqttTelemetryBatch.parser().parseFrom(wire, OFFSET, wire.length - OFFSET);
        require(ID.matcher(data.getVehicleId()).matches() && ID.matcher(data.getBootId()).matches());
        require(STREAMS.contains(data.getStream()) && data.getRecordsCount() >= 1 && data.getRecordsCount() <= 128);
        require(topic.equals("fleet/v1/" + data.getVehicleId() + "/up/" + data.getStream()));
        long expected = data.getRecords(0).getSeq();
        for (var item : data.getRecordsList()) {
            require(item.getSeq() >= 0 && item.getSeq() == expected++);
            require(item.getReportIntervalMs() >= 100 && item.getReportIntervalMs() <= 60000);
            require(item.hasSignal() || item.hasPerception());
        }
        return new TelemetryBatch(HexFormat.of().formatHex(id), data, streamBoot(data));
    }

    private static void require(boolean valid) {
        if (!valid) throw new IllegalArgumentException("Invalid telemetry batch");
    }

    private static MessageDigest hash(String algorithm) {
        try { return MessageDigest.getInstance(algorithm); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }

    // RFC 9562 UUIDv5 in the URL namespace, identical to the existing vehicle/boot/stream key.
    private static String streamBoot(MqttTelemetryBatch batch) {
        var sha = hash("SHA-1");
        sha.update(HexFormat.of().parseHex("6ba7b8119dad11d180b400c04fd430c8"));
        var name = "fleet:v1:" + batch.getVehicleId() + ":" + batch.getBootId() + ":" + batch.getStream();
        byte[] bytes = sha.digest(name.getBytes(UTF_8));
        bytes[6] = (byte) ((bytes[6] & 0x0f) | 0x50);
        bytes[8] = (byte) ((bytes[8] & 0x3f) | 0x80);
        var buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong()).toString();
    }

    ProducerRecord<byte[], byte[]> record(String topic, MqttTelemetryRecord item) {
        byte[] vehicle = data.getVehicleId().getBytes(UTF_8);
        var message = new ProducerRecord<>(topic, vehicle, item.hasSignal()
                ? item.getSignal().toByteArray() : item.getPerception().toByteArray());
        message.headers().add("vehicle_id", vehicle)
                .add("boot_id", boot.getBytes(UTF_8))
                .add("source_boot_id", data.getBootId().getBytes(UTF_8))
                .add("stream_id", data.getStream().getBytes(UTF_8))
                .add("seq", Long.toString(item.getSeq()).getBytes(UTF_8))
                .add("kind", ("RECORD_KIND_" + item.getBodyCase().name()).getBytes(UTF_8))
                .add("report_interval_ms", Integer.toString(item.getReportIntervalMs()).getBytes(UTF_8))
                .add("payload_format", "protobuf-v1".getBytes(UTF_8));
        return message;
    }

    String ackTopic() {
        return "fleet/v1/" + data.getVehicleId() + "/ack/" + data.getStream();
    }

    byte[] ack() {
        // All text fields have been restricted to the ASCII identity alphabet above.
        return ("""
                {"batch_id":"%s","boot_id":"%s","first_seq":%d,"last_seq":%d,"stream":"%s","vehicle_id":"%s","version":1}""")
                .formatted(id, data.getBootId(), data.getRecords(0).getSeq(),
                        data.getRecords(data.getRecordsCount()-1).getSeq(), data.getStream(), data.getVehicleId())
                .getBytes(UTF_8);
    }
}
