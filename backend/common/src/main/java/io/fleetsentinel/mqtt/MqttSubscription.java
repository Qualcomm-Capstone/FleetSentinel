package io.fleetsentinel.mqtt;

import java.util.Arrays;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;

/** Maintains the QoS 1 subscriptions on one role's client. The owner handles publishing and client shutdown. */
public final class MqttSubscription {
    private static final System.Logger LOG = System.getLogger(MqttSubscription.class.getName());
    private final IMqttAsyncClient client;
    private final MqttConnectOptions options;
    private final ScheduledExecutorService connector;
    private volatile boolean subscribed;

    public MqttSubscription(IMqttAsyncClient client, MqttConnectOptions options) {
        this.client = client;
        this.options = options;
        connector = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("mqtt-connect-" + client.getClientId()).factory());
    }

    public void start(MqttCallback callback, int retrySeconds, String... topics) {
        client.setCallback(callback);
        int[] qos = new int[topics.length];
        Arrays.fill(qos, 1);
        connector.scheduleWithFixedDelay(() -> connect(topics, qos), 0, retrySeconds, TimeUnit.SECONDS);
    }

    private void connect(String[] topics, int[] qos) {
        if (ready()) return;
        subscribed = false;
        try {
            if (!client.isConnected()) client.connect(options).waitForCompletion(10_000);
            var token = client.subscribe(topics, qos);
            token.waitForCompletion(10_000);
            // SUBACK may deny or downgrade individual topics without dropping the broker connection.
            subscribed = Arrays.equals(token.getGrantedQos(), qos);
            if (!subscribed) LOG.log(System.Logger.Level.WARNING, "MQTT QoS 1 not granted for {0}", client.getClientId());
        } catch (MqttException failure) {
            LOG.log(System.Logger.Level.WARNING, "MQTT subscription unavailable for {0} (code {1})",
                    client.getClientId(), failure.getReasonCode());
        }
    }

    public boolean ready() {
        return !connector.isShutdown() && subscribed && client.isConnected();
    }

    public void disconnected() {
        subscribed = false;
    }

    public void stop() {
        connector.shutdownNow();
        subscribed = false;
    }
}
