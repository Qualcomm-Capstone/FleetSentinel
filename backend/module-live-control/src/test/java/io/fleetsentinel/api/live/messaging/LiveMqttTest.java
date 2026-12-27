package io.fleetsentinel.api.live.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

import io.fleetsentinel.api.live.application.LiveControl;
import io.fleetsentinel.api.live.messaging.consumer.LiveMqttConsumer;
import io.fleetsentinel.api.live.messaging.producer.LiveCommandProducer;
import io.fleetsentinel.api.live.model.PendingCommand;
import io.fleetsentinel.mqtt.MqttTls;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class LiveMqttTest {
    private final MqttAsyncClient client = mock(MqttAsyncClient.class);
    private final MqttConnectOptions options = new MqttConnectOptions();

    @Test void rejectsPlaintextBeforeReadingCertificates() {
        assertThatThrownBy(() -> new LiveMqttConnection("tcp://localhost:1883", Path.of("missing")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("TLS");
    }

    @Test void rejectsPathsAsCertificateIdentities() {
        assertThatThrownBy(() -> MqttTls.options("ssl://localhost:8883", Path.of("missing"), "../clip-service"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
    }

    @Test void dispatchRequiresAllSubscriptionsAndStopsOnConnectionLoss() throws Exception {
        var subscribed = mock(IMqttToken.class);
        when(client.connect(options)).thenReturn(mock(IMqttToken.class));
        when(client.isConnected()).thenReturn(false, true);
        when(client.subscribe(new String[]{"fleet/v1/+/reported", "fleet/v1/+/live/congestion",
                "fleet/v1/+/up/status", "fleet/v1/+/up/event"}, new int[]{1, 1, 1, 1})).thenReturn(subscribed);
        when(subscribed.getGrantedQos()).thenReturn(new int[]{1, 1, 1, 0}, new int[]{1, 1, 1, 1});
        try (var connection = new LiveMqttConnection(options, client);
             var consumer = new LiveMqttConsumer(connection, mock(LiveControl.class), new ObjectMapper())) {
            var producer = new LiveCommandProducer(connection);
            String topic = "fleet/v1/vehicle-1/command";
            var command = new PendingCommand(1L, "vehicle-1", "hello");
            consumer.start();
            verify(subscribed, timeout(1000)).getGrantedQos();
            assertThat(producer.publish(command)).isFalse();
            await().atMost(Duration.ofSeconds(5)).until(producer::ready);
            assertThat(producer.publish(command)).isTrue();
            verify(client).publish(topic, "hello".getBytes(java.nio.charset.StandardCharsets.UTF_8), 1, false);
            consumer.connectionLost(new IllegalStateException());
            assertThat(connection.ready()).isFalse();
        }
        verify(client).close(true);
    }

    @Test void ignoresRetainedAndOversizeMessagesAndIsolatesReceiverErrors() throws Exception {
        var application = mock(LiveControl.class);
        var json = new ObjectMapper();
        try (var connection = new LiveMqttConnection(options, client);
             var consumer = new LiveMqttConsumer(connection, application, json)) {
            String topic = "fleet/v1/vehicle-1/reported";
            Map<String, Object> report = Map.of("command_id", "received");
            var retained = new MqttMessage(json.writeValueAsBytes(report));
            retained.setRetained(true);
            consumer.messageArrived(topic, retained);
            consumer.messageArrived(topic, new MqttMessage(new byte[TelemetryEnvelope.MAX_BYTES + 1]));
            consumer.messageArrived(topic, new MqttMessage(new byte[0]));
            consumer.messageArrived("fleet/v1/vehicle-1/unknown", new MqttMessage(json.writeValueAsBytes(report)));
            consumer.messageArrived(topic, new MqttMessage(json.writeValueAsBytes(report)));
            consumer.messageArrived("fleet/v1/vehicle-2/live/congestion", new MqttMessage(json.writeValueAsBytes(report)));
            verify(application, timeout(2000)).report("vehicle-2", true, report);
            verify(application).report("vehicle-1", false, report);
            verifyNoMoreInteractions(application);
        }
    }
}
