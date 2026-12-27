package io.fleetsentinel.ingestion.messaging.producer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.*;

import io.fleetsentinel.ingestion.dto.TelemetryAck;
import io.fleetsentinel.ingestion.messaging.MqttConnection;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class TelemetryAckProducerTest {
    @Test void sendsCanonicalAckAndCountsUnavailableBroker() throws Exception {
        var connection = mock(MqttConnection.class);
        String topic = "fleet/v1/vehicle-1/ack/history";
        byte[] payload = """
                {"batch_id":"abc","boot_id":"boot-1","first_seq":7,"last_seq":8,"stream":"history","vehicle_id":"vehicle-1","version":1}""".getBytes(UTF_8);
        doThrow(new MqttException(MqttException.REASON_CODE_CLIENT_NOT_CONNECTED)).when(connection).publish(topic, payload);
        var producer = new TelemetryAckProducer(connection, new ObjectMapper());
        var ack = new TelemetryAck("abc", "boot-1", 7, 8, "history", "vehicle-1", 1);
        producer.publish(ack);
        producer.stop();
        verify(connection).publish(topic, payload);
        verify(connection).reject();
        producer.publish(ack);
        verify(connection, times(2)).reject();
    }
}
