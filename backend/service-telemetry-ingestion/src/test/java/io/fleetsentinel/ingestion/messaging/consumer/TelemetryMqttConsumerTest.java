package io.fleetsentinel.ingestion.messaging.consumer;

import static org.mockito.Mockito.*;

import io.fleetsentinel.ingestion.application.TelemetryIngestionService;
import io.fleetsentinel.ingestion.messaging.MqttConnection;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.Test;

class TelemetryMqttConsumerTest {
    @Test void subscribesToSharedFilterAndSignalsConnectionLoss() throws Exception {
        var connection = mock(MqttConnection.class);
        var consumer = new TelemetryMqttConsumer(connection, mock(TelemetryIngestionService.class));
        consumer.start();
        verify(connection).subscribe(consumer, "$share/ingestion/fleet/v1/+/up/+");
        consumer.connectionLost(new IllegalStateException());
        verify(connection).disconnected();
        consumer.stop();
        verify(connection).stopSubscription();
    }

    @Test void rejectsRetainedOversizeAndCorruptMessagesBeforeDelivery() throws Exception {
        var connection = mock(MqttConnection.class);
        var service = mock(TelemetryIngestionService.class);
        var consumer = new TelemetryMqttConsumer(connection, service);
        String topic = "fleet/v1/vehicle-1/up/status";
        var retained = new MqttMessage(new byte[]{1});
        retained.setRetained(true);
        consumer.messageArrived(topic, retained);
        consumer.messageArrived(topic, new MqttMessage(new byte[TelemetryEnvelope.MAX_BYTES + 1]));
        consumer.messageArrived(topic, new MqttMessage(new byte[]{1}));
        consumer.stop();
        verify(connection, times(3)).reject();
        verifyNoInteractions(service);
    }
}
