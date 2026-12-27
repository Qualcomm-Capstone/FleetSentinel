package io.fleetsentinel.mqtt;

import java.nio.file.Path;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.pem.PemSslStoreBundle;
import org.springframework.boot.ssl.pem.PemSslStoreDetails;

/** Each MQTT role uses its own certificate, client and application-managed retries. */
public final class MqttTls {
    private MqttTls() {}

    public static MqttConnectOptions options(String uri, Path pki, String clientId) {
        if (!uri.startsWith("ssl://")) throw new IllegalArgumentException("MQTT requires TLS");
        if (!clientId.matches("[a-zA-Z0-9_-]{1,80}")) throw new IllegalArgumentException("invalid MQTT client identity");
        var keys = PemSslStoreDetails.forCertificate(pki.resolve(clientId + ".crt").toUri().toString())
                .withPrivateKey(pki.resolve(clientId + ".key").toUri().toString());
        var trust = PemSslStoreDetails.forCertificate(pki.resolve("ca.crt").toUri().toString());
        var options = new MqttConnectOptions();
        options.setSocketFactory(SslBundle.of(new PemSslStoreBundle(keys, trust)).createSslContext().getSocketFactory());
        options.setHttpsHostnameVerificationEnabled(true);
        options.setCleanSession(true);
        options.setAutomaticReconnect(false);
        options.setConnectionTimeout(10);
        options.setKeepAliveInterval(30);
        return options;
    }
}
