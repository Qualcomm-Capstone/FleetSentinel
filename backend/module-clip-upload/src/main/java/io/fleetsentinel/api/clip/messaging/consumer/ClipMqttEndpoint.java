package io.fleetsentinel.api.clip.messaging.consumer;

import io.fleetsentinel.api.clip.config.ClipMqttProperties;
import io.fleetsentinel.api.clip.dto.ClipReply;
import io.fleetsentinel.api.clip.messaging.producer.ClipMqttReplyProducer;
import io.fleetsentinel.mqtt.MqttSubscription;
import io.fleetsentinel.mqtt.MqttTls;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Bounded transport adapter. DB state and edge retries survive lost MQTT replies. */
@Component
@Slf4j
@ConditionalOnProperty(prefix = "fleetsentinel.clips", name = {"enabled", "mqtt.enabled"}, havingValue = "true")
public class ClipMqttEndpoint implements MqttCallback {
    private static final String FILTER = "$share/clip-control/fleet/v1/+/clip/request";
    private final ClipMqttHandler handler;
    private final ClipMqttReplyProducer replies;
    private final MqttAsyncClient client;
    private final MqttSubscription subscription;
    private final Counter rejected;
    private final Timer handlerDuration;
    private final ThreadPoolExecutor requests = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(16), Thread.ofPlatform().name("clip-mqtt-request-", 0).factory());

    @Autowired
    public ClipMqttEndpoint(ClipMqttHandler handler, ClipMqttReplyProducer replies, ClipMqttProperties properties,
                            MeterRegistry meters) throws MqttException {
        this(handler, replies, meters,
                MqttTls.options(properties.getUri(), properties.getPkiDirectory(), properties.getClientId()),
                new MqttAsyncClient(properties.getUri(), properties.getClientId(), new MemoryPersistence()));
    }

    ClipMqttEndpoint(ClipMqttHandler handler, ClipMqttReplyProducer replies, MeterRegistry meters,
                     MqttConnectOptions options, MqttAsyncClient client) {
        this.handler = handler;
        this.replies = replies;
        this.client = client;
        options.setMaxInflight(20);
        subscription = new MqttSubscription(client, options);
        rejected = meters.counter("clip.mqtt.rejected");
        handlerDuration = meters.timer("clip.mqtt.handler.duration");
        Gauge.builder("clip.mqtt.queue.size", requests, pool -> pool.getQueue().size()).register(meters);
        Gauge.builder("clip.mqtt.active", requests, ThreadPoolExecutor::getActiveCount).register(meters);
    }

    @PostConstruct void start() {
        subscription.start(this, 5, FILTER);
    }

    @Override public void connectionLost(Throwable cause) {
        subscription.disconnected();
        log.warn("Clip MQTT disconnected. The edge can retry unacknowledged requests.");
    }

    @Override public void deliveryComplete(IMqttDeliveryToken token) {}

    @Override public void messageArrived(String topic, MqttMessage message) {
        if (message.isRetained() || message.getPayload().length > ClipReply.MAX_BYTES) return;
        byte[] payload = message.getPayload().clone();
        try {
            requests.execute(() -> handlerDuration.record(() -> handler.handle(topic, payload))
                    .ifPresent(reply -> replies.send(client, reply)));
        } catch (RejectedExecutionException full) {
            rejected.increment();
        }
    }

    @PreDestroy void stop() {
        subscription.stop();
        requests.shutdownNow();
        try { client.disconnectForcibly(0, 1000, false); } catch (MqttException ignored) { }
        try { client.close(true); } catch (MqttException ignored) { }
    }
}
