package io.fleetsentinel.api.telemetry.messaging.consumer;

import io.fleetsentinel.api.telemetry.application.AlertArchiveService;
import io.fleetsentinel.api.telemetry.application.AlertStreamService;
import io.fleetsentinel.api.telemetry.model.AlertMessage;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** 실시간 전송과 영구 저장은 서로 다른 컨슈머 그룹에서 독립적으로 처리한다. */
@Component
@Slf4j
@RequiredArgsConstructor
public class KafkaAlertConsumer {

    private final ObjectMapper json;
    private final AlertStreamService streams;
    private final AlertArchiveService archive;

    @KafkaListener(
            topics = "${fleetsentinel.alerts.topic:fleet.alerts}",
            groupId = "${fleetsentinel.alerts.consumer-group}")
    public void consume(ConsumerRecord<String, String> record) {
        decode(record).ifPresent(streams::publish);
    }

    @KafkaListener(topics = "${fleetsentinel.alerts.topic:fleet.alerts}",
            groupId = "${fleetsentinel.alerts.archive-group:fleetsentinel-operational-alert-archive}",
            containerFactory = "alertArchiveListenerFactory",
            autoStartup = "${spring.kafka.listener.auto-startup:true}")
    public void archive(ConsumerRecord<String, String> record) {
        decode(record).ifPresent(archive::archive);
    }

    // 잘못된 메시지만 건너뛴다. 저장 실패는 리스너 컨테이너에 전파해 같은 offset을 다시 처리한다.
    private Optional<AlertMessage> decode(ConsumerRecord<String, String> record) {
        try {
            AlertMessage alert = json.readValue(record.value(), AlertMessage.class);
            if (alert == null || (record.key() != null && !record.key().equals(alert.vehicleId()))) {
                throw new IllegalArgumentException("Invalid alert payload or Kafka key");
            }
            return Optional.of(alert);
        } catch (JacksonException | IllegalArgumentException error) {
            log.warn("잘못된 알림을 건너뜀: topic={} partition={} offset={} reason={}",
                    record.topic(), record.partition(), record.offset(), error.getMessage());
            return Optional.empty();
        }
    }
}
