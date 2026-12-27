package io.fleetsentinel.api.live.messaging;

import io.fleetsentinel.mqtt.MqttSubscription;
import io.fleetsentinel.mqtt.MqttTls;
import java.nio.file.Path;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/** Share the command-service identity and subscription readiness across reads and writes. */
@Slf4j
public final class LiveMqttConnection implements AutoCloseable {
    private static final String CLIENT_ID = "command-service";
    private final MqttAsyncClient client;
    private final MqttSubscription subscription;

    public LiveMqttConnection(String uri, Path pki) {
        this(MqttTls.options(uri, pki, CLIENT_ID), client(uri));
    }

    LiveMqttConnection(MqttConnectOptions options, MqttAsyncClient client) {
        this.client = client;
        this.subscription = new MqttSubscription(client, options);
    }

    private static MqttAsyncClient client(String uri) {
        try {
            return new MqttAsyncClient(uri, CLIENT_ID, new MemoryPersistence());
        } catch (MqttException failure) {
            throw new IllegalStateException("Cannot create live MQTT client", failure);
        }
    }

    public void subscribe(MqttCallback callback, String... topics) {
        subscription.start(callback, 2, topics);
    }

    public boolean ready() {
        return subscription.ready();
    }

    public void disconnected() {
        subscription.disconnected();
    }

    public boolean publish(String topic, byte[] payload) {
        if (!ready()) return false;
        try {
            client.publish(topic, payload, 1, false);
            return true;
        } catch (MqttException unavailable) {
            return false;
        }
    }

    @Override public void close() {
        subscription.stop();
        try {
            client.disconnectForcibly(0, 1000, false);
        } catch (MqttException disconnected) {
            log.debug("Live MQTT client already disconnected");
        } finally {
            try {
                client.close(true);
            } catch (MqttException failure) {
                log.warn("Could not close live MQTT client (code {})", failure.getReasonCode());
            }
        }
    }
}
