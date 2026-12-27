package io.fleetsentinel.ingestion.messaging.producer;

import io.fleetsentinel.ingestion.dto.TelemetryAck;
import io.fleetsentinel.ingestion.messaging.MqttConnection;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
@RequiredArgsConstructor
public final class TelemetryAckProducer {
    private final MqttConnection connection;
    private final ObjectMapper json;
    private final ExecutorService replies = MqttConnection.worker("mqtt-ack");

    /** Keep MQTT I/O off the Kafka completion thread. A missing ACK causes a vehicle retry. */
    public void publish(TelemetryAck ack) {
        try {
            replies.execute(() -> {
                String topic = "fleet/v1/" + ack.vehicleId() + "/ack/" + ack.stream();
                try {
                    connection.publish(topic, json.writeValueAsBytes(ack));
                } catch (MqttException unavailable) {
                    connection.reject();
                }
            });
        } catch (RejectedExecutionException full) {
            connection.reject();
        }
    }

    @PreDestroy void stop() throws InterruptedException {
        replies.shutdown();
        if (!replies.awaitTermination(2, TimeUnit.SECONDS)) replies.shutdownNow();
    }
}
