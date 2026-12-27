package io.fleetsentinel.api.live.messaging.consumer;

import com.google.protobuf.InvalidProtocolBufferException;
import io.fleetsentinel.api.live.application.LiveControl;
import io.fleetsentinel.api.live.messaging.LiveMqttConnection;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@RequiredArgsConstructor
public final class LiveMqttConsumer implements MqttCallback, AutoCloseable {
    private static final TypeReference<Map<String, Object>> REPORT = new TypeReference<>() {};
    private final LiveMqttConnection connection;
    private final LiveControl control;
    private final ObjectMapper json;
    private final ThreadPoolExecutor inbox = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(512), Thread.ofPlatform().name("live-mqtt-receive").factory());

    public void start() {
        connection.subscribe(this, "fleet/v1/+/reported", "fleet/v1/+/live/congestion",
                "fleet/v1/+/up/status", "fleet/v1/+/up/event");
    }

    @Override public void connectionLost(Throwable cause) {
        connection.disconnected();
    }

    @Override public void deliveryComplete(IMqttDeliveryToken token) {}

    @Override public void messageArrived(String topic, MqttMessage message) {
        if (message.isRetained() || message.getPayload().length > TelemetryEnvelope.MAX_BYTES) return;
        byte[] payload = message.getPayload().clone();
        try {
            inbox.execute(() -> {
                try {
                    consume(topic, payload);
                } catch (RuntimeException | InvalidProtocolBufferException failure) {
                    log.warn("Live MQTT message rejected ({})", failure.getClass().getSimpleName());
                }
            });
        } catch (RejectedExecutionException full) {
            log.debug("Live MQTT inbox full or stopped");
        }
    }

    void consume(String topic, byte[] payload) throws InvalidProtocolBufferException {
        String[] parts = topic.split("/");
        if (parts.length < 4 || !"fleet".equals(parts[0]) || !"v1".equals(parts[1])) return;
        if (parts.length == 5 && "up".equals(parts[3])) {
            control.observe(TelemetryEnvelope.parse(topic, payload));
            return;
        }
        boolean congestion = parts.length == 5 && "live".equals(parts[3]) && "congestion".equals(parts[4]);
        if (!congestion && !(parts.length == 4 && "reported".equals(parts[3]))) return;
        var report = json.readValue(payload, REPORT);
        if (report != null) control.report(parts[2], congestion, report);
    }

    @Override public void close() {
        inbox.shutdownNow();
    }
}
