package io.fleetsentinel.ingestion.messaging;

import io.fleetsentinel.ingestion.config.IngestionProperties;
import io.fleetsentinel.mqtt.MqttSubscription;
import io.fleetsentinel.mqtt.MqttTls;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.springframework.stereotype.Component;

/** The subscription and its ACKs share one certificate-bound broker session. */
@Component
public final class MqttConnection {
    private static final String CLIENT_ID = "bridge";
    private final MqttAsyncClient client;
    private final MqttSubscription subscription;
    private final Counter rejected;

    public MqttConnection(IngestionProperties settings, MeterRegistry meters) throws MqttException {
        var options = MqttTls.options(settings.mqttUri(), settings.pki(), CLIENT_ID);
        options.setMaxInflight(256);
        client = new MqttAsyncClient(settings.mqttUri(), CLIENT_ID, new MemoryPersistence());
        subscription = new MqttSubscription(client, options);
        rejected = meters.counter("fleet.bridge.rejected");
        Gauge.builder("fleet.bridge.connected", this, m -> m.isReady() ? 1 : 0).register(meters);
    }

    public void subscribe(MqttCallback callback, String topic) {
        subscription.start(callback, 2, topic);
    }

    public void disconnected() {
        subscription.disconnected();
    }

    public void stopSubscription() {
        subscription.stop();
    }

    public boolean isReady() {
        return subscription.ready();
    }

    public void publish(String topic, byte[] payload) throws MqttException {
        client.publish(topic, payload, 1, false);
    }

    public void reject() {
        rejected.increment();
    }

    public static ThreadPoolExecutor worker(String name) {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(256),
                Thread.ofPlatform().name(name).factory());
    }

    // Spring destroys the consumer and producer before closing their shared connection.
    @PreDestroy void close() throws MqttException {
        subscription.stop();
        try { client.disconnectForcibly(1000, 2000, false); }
        finally { client.close(true); }
    }
}
