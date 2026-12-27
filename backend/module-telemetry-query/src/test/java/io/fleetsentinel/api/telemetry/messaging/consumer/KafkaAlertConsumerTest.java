package io.fleetsentinel.api.telemetry.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import io.fleetsentinel.api.telemetry.application.AlertArchiveService;
import io.fleetsentinel.api.telemetry.application.AlertStreamService;
import io.fleetsentinel.api.telemetry.model.AlertMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import tools.jackson.databind.ObjectMapper;

class KafkaAlertConsumerTest {

    private static final String SENSOR = """
            {"eventId":"sensor-1","type":"SENSOR_FAULT","severity":"CRITICAL",
            "vehicleId":"vehicle-1","bootId":"boot-1","sourceSeq":7,
            "eventTimeMs":1000,"detectedAtMs":1100,"message":"센서 오류 보고"}
            """;
    private final AlertStreamService streams = mock(AlertStreamService.class);
    private final AlertArchiveService archive = mock(AlertArchiveService.class);
    private final KafkaAlertConsumer consumer = new KafkaAlertConsumer(new ObjectMapper(), streams, archive);
    private final ArgumentCaptor<AlertMessage> alert = ArgumentCaptor.forClass(AlertMessage.class);

    @Test
    void parsesFlinkContract() {
        String value = """
                {"eventId":"vehicle-1:ODD_EXITED:boot-1:7","type":"ODD_EXITED",
                "severity":"WARNING","vehicleId":"vehicle-1","bootId":"boot-1",
                "sourceSeq":7,"eventTimeMs":1000,"detectedAtMs":1100,
                "location":"test-map","latitude":1.2,"longitude":3.4,
                "message":"차량이 ODD 경계를 벗어났다"}
                """;

        consumer.consume(new ConsumerRecord<>("fleet.alerts", 0, 3, "vehicle-1", value));

        verify(streams).publish(alert.capture());
        assertThat(alert.getValue().eventId()).isEqualTo("vehicle-1:ODD_EXITED:boot-1:7");
        assertThat(alert.getValue().type()).isEqualTo(AlertMessage.Type.ODD_EXITED);
        verifyNoInteractions(archive);
    }

    @Test
    void acceptsSensorAlertWithoutInventingCoordinates() {
        var record = new ConsumerRecord<>("fleet.alerts", 0, 6, "vehicle-1", SENSOR);
        consumer.consume(record);
        consumer.archive(record);

        verify(streams).publish(alert.capture());
        assertThat(alert.getValue().type()).isEqualTo(AlertMessage.Type.SENSOR_FAULT);
        assertThat(alert.getValue().latitude()).isNull();
        verify(archive).archive(alert.getValue());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"not-json", "null", """
            {"eventId":"bad-odd","type":"ODD_EXITED","severity":"WARNING",
            "vehicleId":"vehicle-1","bootId":"boot-1","sourceSeq":7,
            "eventTimeMs":1000,"detectedAtMs":1100,"message":"ODD 이탈"}
            """})
    void skipsMalformedAlertsWithoutBlockingThePartition(String value) {
        assertSkipped(new ConsumerRecord<>("fleet.alerts", 0, 4, "vehicle-1", value));
    }

    @Test
    void skipsMismatchedKafkaKey() {
        assertSkipped(new ConsumerRecord<>("fleet.alerts", 0, 4, "another-vehicle", SENSOR));
    }

    @Test
    void propagatesArchiveFailuresForRetry() {
        var failure = new DataAccessResourceFailureException("offline");
        doThrow(failure).when(archive).archive(any());
        assertThatThrownBy(() -> consumer.archive(new ConsumerRecord<>("fleet.alerts", 0, 6, null, SENSOR)))
                .isSameAs(failure);
        verifyNoInteractions(streams);
    }

    private void assertSkipped(ConsumerRecord<String, String> record) {
        consumer.consume(record);
        consumer.archive(record);
        verifyNoInteractions(streams, archive);
    }
}
