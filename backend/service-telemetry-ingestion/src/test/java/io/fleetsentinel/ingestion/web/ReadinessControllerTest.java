package io.fleetsentinel.ingestion.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import io.fleetsentinel.ingestion.IngestionApplication;
import io.fleetsentinel.ingestion.messaging.MqttConnection;
import io.fleetsentinel.ingestion.messaging.consumer.TelemetryMqttConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(classes = IngestionApplication.class, webEnvironment = SpringBootTest.WebEnvironment.NONE)
class ReadinessControllerTest {
    @MockitoBean MqttConnection connection;
    @MockitoBean TelemetryMqttConsumer consumer;

    @Test void reportsSubscriptionLossAndRecovery(@Autowired ReadinessController controller) {
        when(connection.isReady()).thenReturn(false, true, false);
        assertThat(controller.ready().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(controller.ready().getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(controller.ready().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }
}
