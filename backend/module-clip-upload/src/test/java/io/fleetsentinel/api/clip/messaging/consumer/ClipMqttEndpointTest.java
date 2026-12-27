package io.fleetsentinel.api.clip.messaging.consumer;

import static org.mockito.Mockito.*;

import io.fleetsentinel.api.clip.dto.ClipReply;
import io.fleetsentinel.api.clip.messaging.producer.ClipMqttReplyProducer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class ClipMqttEndpointTest {
    private final MqttAsyncClient client = mock(MqttAsyncClient.class);
    private final ClipMqttHandler handler = mock(ClipMqttHandler.class);
    private final ClipMqttEndpoint endpoint = new ClipMqttEndpoint(handler, mock(ClipMqttReplyProducer.class),
            new SimpleMeterRegistry(), new MqttConnectOptions(), client);

    @AfterEach void stop() {
        endpoint.stop();
    }

    @Test void retriesDeniedSubscriptionWhileBrokerConnectionStaysOpen() throws Exception {
        var token = subscription(128);
        endpoint.start();
        verify(token, timeout(7_000).times(2)).getGrantedQos();
        verify(client, never()).connect(any(MqttConnectOptions.class));
    }

    @Test void callbackDropsRetainedAndOversizedRequestsBeforeQueueing() throws Exception {
        subscription(1);
        endpoint.start();
        var callback = ArgumentCaptor.forClass(MqttCallback.class);
        verify(client).setCallback(callback.capture());
        var topic = "fleet/v1/vehicle-1/clip/request";
        var retained = new MqttMessage(new byte[]{1});
        retained.setRetained(true);
        callback.getValue().messageArrived(topic, retained);
        callback.getValue().messageArrived(topic, new MqttMessage(new byte[ClipReply.MAX_BYTES + 1]));
        callback.getValue().messageArrived(topic, new MqttMessage(new byte[]{2}));
        verify(handler, timeout(2_000)).handle(topic, new byte[]{2});
        verifyNoMoreInteractions(handler);
    }

    private IMqttToken subscription(int firstGrant) throws Exception {
        var token = mock(IMqttToken.class);
        when(client.isConnected()).thenReturn(true);
        when(client.subscribe(new String[]{"$share/clip-control/fleet/v1/+/clip/request"}, new int[]{1}))
                .thenReturn(token);
        when(token.getGrantedQos()).thenReturn(new int[]{firstGrant}, new int[]{1});
        return token;
    }
}
