package io.fleetsentinel.ingestion.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.fleetsentinel.mqtt.TelemetryEnvelope;

/** The vehicle matches the original boot ID and exact sequence range before clearing its outbox. */
public record TelemetryAck(
        @JsonProperty("batch_id") String batchId,
        @JsonProperty("boot_id") String bootId,
        @JsonProperty("first_seq") long firstSeq,
        @JsonProperty("last_seq") long lastSeq,
        String stream,
        @JsonProperty("vehicle_id") String vehicleId,
        int version) {
    public static TelemetryAck from(TelemetryEnvelope batch) {
        var data = batch.data();
        var records = data.getRecordsList();
        return new TelemetryAck(batch.id(), data.getBootId(), records.getFirst().getSeq(),
                records.getLast().getSeq(), data.getStream(), data.getVehicleId(), 1);
    }
}
