package io.fleetsentinel.api.clip.messaging.producer;

import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.dto.ClipReply;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Respond through the subscriber's MQTT connection, preserving the caller's correlation ID. */
@Component
@Slf4j
@ConditionalOnProperty(prefix = "fleetsentinel.clips", name = {"enabled", "mqtt.enabled"}, havingValue = "true")
public class ClipMqttReplyProducer {
    private final Timer duration;

    public ClipMqttReplyProducer(MeterRegistry meters) {
        duration = meters.timer("clip.mqtt.reply.duration");
    }

    public void send(IMqttAsyncClient client, ClipReply reply) {
        byte[] wire = encode(reply, reply.status(), reply.data());
        if (wire.length > ClipReply.MAX_BYTES) wire = encode(reply, 413, Map.of("error", "response_too_large"));
        var sample = Timer.start();
        try {
            client.publish("fleet/v1/" + reply.vehicle() + "/clip/response", wire, 1, false).waitForCompletion(10_000);
        } catch (MqttException e) {
            log.debug("Clip MQTT response lost. The edge can replay the operation.");
        } finally {
            sample.stop(duration);
        }
    }

    private byte[] encode(ClipReply reply, int status, Object data) {
        return ClipJson.MAPPER.writeValueAsBytes(Map.of("version", 1, "correlation_id", reply.correlationId(),
                "operation", reply.operation(), "status", status, "data", data));
    }
}
