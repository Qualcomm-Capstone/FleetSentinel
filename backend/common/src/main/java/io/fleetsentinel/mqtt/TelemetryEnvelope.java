package io.fleetsentinel.mqtt;

import com.google.protobuf.InvalidProtocolBufferException;
import io.fleetsentinel.gateway.proto.MqttTelemetryBatch;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Set;
import java.util.regex.Pattern;

/** Validates the same edge wire contract for ingestion and the live dashboard. */
public record TelemetryEnvelope(String id, MqttTelemetryBatch data) {
    public static final int MAX_BYTES = 65536;
    private static final byte[] MAGIC = {'F', 'S', 'M', 'Q', 3};
    private static final int OFFSET = MAGIC.length + 32;
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,80}");
    private static final Set<String> STREAMS = Set.of("event", "status", "history");

    public static TelemetryEnvelope parse(String topic, byte[] wire) throws InvalidProtocolBufferException {
        require(wire.length > OFFSET && wire.length <= MAX_BYTES && Arrays.equals(
                MAGIC, 0, MAGIC.length, wire, 0, MAGIC.length));
        // Hash the received bytes, preserving unknown fields and the sender's original map order.
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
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
        return new TelemetryEnvelope(HexFormat.of().formatHex(id), data);
    }

    private static void require(boolean valid) {
        if (!valid) throw new IllegalArgumentException("Invalid telemetry batch");
    }
}
