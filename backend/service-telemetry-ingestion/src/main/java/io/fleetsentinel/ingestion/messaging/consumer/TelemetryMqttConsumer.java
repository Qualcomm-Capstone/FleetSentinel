package io.fleetsentinel.ingestion.messaging.consumer;

import com.google.protobuf.InvalidProtocolBufferException;
import io.fleetsentinel.ingestion.application.TelemetryIngestionService;
import io.fleetsentinel.ingestion.messaging.MqttConnection;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public final class TelemetryMqttConsumer implements MqttCallback {
    private static final String FILTER = "$share/ingestion/fleet/v1/+/up/+";
    private final MqttConnection connection;
    private final TelemetryIngestionService ingestion;
    private final ExecutorService requests = MqttConnection.worker("mqtt-receive");

    @PostConstruct void start() {
        connection.subscribe(this, FILTER);
    }

    @Override public void connectionLost(Throwable cause) { connection.disconnected(); }
    @Override public void deliveryComplete(IMqttDeliveryToken token) {}

    @Override public void messageArrived(String topic, MqttMessage message) {
        byte[] payload = message.getPayload();
        if (message.isRetained() || payload.length > TelemetryEnvelope.MAX_BYTES) {
            connection.reject();
            return;
        }
        // The MQTT network callback must not wait for a Kafka producer slot.
        try {
            requests.execute(() -> {
                try {
                    if (!ingestion.ingest(TelemetryEnvelope.parse(topic, payload))) connection.reject();
                } catch (InvalidProtocolBufferException | IllegalArgumentException invalid) {
                    connection.reject();
                }
            });
        } catch (RejectedExecutionException full) {
            connection.reject();
        }
    }

    @PreDestroy void stop() throws InterruptedException {
        connection.stopSubscription();
        requests.shutdown();
        if (!requests.awaitTermination(5, TimeUnit.SECONDS)) requests.shutdownNow();
    }
}
