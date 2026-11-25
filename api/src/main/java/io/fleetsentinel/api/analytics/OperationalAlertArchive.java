package io.fleetsentinel.api.analytics;

import io.fleetsentinel.api.alert.AlertMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Component
@RequiredArgsConstructor
@Slf4j
public class OperationalAlertArchive {
    private final ObjectMapper json;
    private final JdbcClient jdbc;

    @KafkaListener(topics = "${fleetsentinel.alerts.topic:fleet.alerts}",
            groupId = "${fleetsentinel.alerts.archive-group:fleetsentinel-operational-alert-archive}",
            containerFactory = "alertArchiveListenerFactory")
    public void consume(ConsumerRecord<String, String> record) {
        AlertMessage alert;
        try {
            alert = json.readValue(record.value(), AlertMessage.class);
            if (alert == null || (record.key() != null && !record.key().equals(alert.vehicleId()))) {
                throw new IllegalArgumentException("Invalid alert payload or Kafka key");
            }
        } catch (JacksonException | IllegalArgumentException error) {
            log.warn("Skipping invalid archived alert at {}:{}:{}", record.topic(), record.partition(), record.offset());
            return;
        }
        switch (alert.type()) {
            case ODD_EXITED, UNPLANNED_STOP, SENSOR_FAULT, TELEMETRY_STALE -> jdbc.sql("""
                            INSERT INTO fleet.operational_alerts_raw
                                (vehicle_id, event_id, kind, event_time_ms, detected_at_ms, message, boot_id, location, latitude, longitude)
                            VALUES (:vehicle, :id, :kind, :time, :detected, :message, :boot, :region, :lat, :lon)
                            """)
                    .param("vehicle", alert.vehicleId())
                    .param("id", alert.eventId())
                    .param("kind", alert.type().name())
                    .param("time", alert.eventTimeMs())
                    .param("detected", alert.detectedAtMs())
                    .param("message", alert.message())
                    .param("boot", alert.bootId() == null ? "" : alert.bootId())
                    .param("region", alert.location() == null ? "" : alert.location())
                    .param("lat", alert.latitude(), java.sql.Types.DOUBLE)
                    .param("lon", alert.longitude(), java.sql.Types.DOUBLE)
                    .update();
            default -> { /* Recovery and escalation do not open a new episode. */ }
        }
    }
}
