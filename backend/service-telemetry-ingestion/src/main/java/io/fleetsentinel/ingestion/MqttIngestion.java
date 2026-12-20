package io.fleetsentinel.ingestion;

import com.google.protobuf.InvalidProtocolBufferException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.file.Path;
import java.util.concurrent.*;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.pem.PemSslStoreBundle;
import org.springframework.boot.ssl.pem.PemSslStoreDetails;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.http.ResponseEntity;

@Slf4j
@RestController
final class MqttIngestion implements MqttCallback {
    private static final String FILTER = "$share/ingestion/fleet/v1/+/up/+";
    private final MqttAsyncClient client;
    private final MqttConnectOptions options = new MqttConnectOptions();
    private final ScheduledExecutorService connector = Executors.newSingleThreadScheduledExecutor();
    private final ThreadPoolExecutor requests = worker("mqtt-receive");
    private final ThreadPoolExecutor replies = worker("mqtt-ack");
    private final BatchDelivery delivery;
    private final Counter rejected;
    private volatile boolean subscribed;

    private static ThreadPoolExecutor worker(String name) {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(256),
                Thread.ofPlatform().name(name).factory());
    }

    MqttIngestion(BatchDelivery delivery, MeterRegistry meters, @Value("${ingestion.mqtt-uri}") String uri,
                  @Value("${ingestion.pki}") Path pki) throws MqttException {
        this.delivery = delivery;
        rejected = meters.counter("fleet.bridge.rejected");
        Gauge.builder("fleet.bridge.connected", this, m -> m.online() ? 1 : 0).register(meters);
        if (!uri.startsWith("ssl://")) throw new IllegalArgumentException("MQTT requires TLS");
        var keys = PemSslStoreDetails.forCertificate(pki.resolve("bridge.crt").toUri().toString())
                .withPrivateKey(pki.resolve("bridge.key").toUri().toString());
        var trust = PemSslStoreDetails.forCertificate(pki.resolve("ca.crt").toUri().toString());
        options.setSocketFactory(SslBundle.of(new PemSslStoreBundle(keys, trust)).createSslContext().getSocketFactory());
        options.setHttpsHostnameVerificationEnabled(true);
        options.setCleanSession(true);
        options.setConnectionTimeout(10);
        options.setKeepAliveInterval(30);
        options.setMaxInflight(256);
        client = new MqttAsyncClient(uri, "bridge", new MemoryPersistence());
        client.setCallback(this);
    }

    @PostConstruct void start() {
        connector.scheduleWithFixedDelay(this::connect, 0, 2, TimeUnit.SECONDS);
    }

    private void connect() {
        if (online()) return;
        try {
            if (!client.isConnected()) client.connect(options).waitForCompletion(10000);
            var subscription = client.subscribe(FILTER, 1);
            subscription.waitForCompletion(10000);
            if (subscription.getGrantedQos()[0] != 1) throw new MqttException(MqttException.REASON_CODE_SUBSCRIBE_FAILED);
            subscribed = true;
        } catch (MqttException failure) {
            subscribed = false;
            log.warn("MQTT subscription unavailable (code {})", failure.getReasonCode());
        }
    }

    private boolean online() { return subscribed && client.isConnected(); }

    @GetMapping("/ready") ResponseEntity<Void> ready() {
        return ResponseEntity.status(online() ? 200 : 503).build();
    }

    @Override public void connectionLost(Throwable cause) { subscribed = false; }
    @Override public void deliveryComplete(IMqttDeliveryToken token) {}

    @Override public void messageArrived(String topic, MqttMessage message) {
        byte[] payload = message.getPayload();
        if (message.isRetained() || payload.length > TelemetryBatch.MAX_BYTES) {
            rejected.increment();
            return;
        }
        // Neither MQTT nor Kafka network callbacks may block waiting for the other broker.
        try {
            requests.execute(() -> {
                try {
                    if (!delivery.submit(TelemetryBatch.parse(topic, payload), this::reply)) rejected.increment();
                } catch (InvalidProtocolBufferException | IllegalArgumentException invalid) {
                    rejected.increment();
                }
            });
        } catch (RejectedExecutionException full) { rejected.increment(); }
    }

    private void reply(TelemetryBatch batch) {
        try {
            replies.execute(() -> {
                try { client.publish(batch.ackTopic(), batch.ack(), 1, false); }
                catch (MqttException unavailable) { rejected.increment(); }
            });
        } catch (RejectedExecutionException full) { rejected.increment(); }
    }

    @PreDestroy void stop() throws MqttException, InterruptedException {
        subscribed = false;
        connector.shutdownNow();
        requests.shutdown();
        if (!requests.awaitTermination(5, TimeUnit.SECONDS)) requests.shutdownNow();
        replies.shutdown();
        replies.awaitTermination(2, TimeUnit.SECONDS);
        try { client.disconnectForcibly(1000, 2000, false); }
        finally { client.close(true); }
    }
}
