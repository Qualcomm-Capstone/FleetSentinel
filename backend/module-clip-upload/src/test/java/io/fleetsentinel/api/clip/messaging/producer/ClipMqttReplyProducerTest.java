package io.fleetsentinel.api.clip.messaging.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.dto.ClipReply;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Map;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class ClipMqttReplyProducerTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sendsCorrelatedQosOneReplyOnVehicleTopicAndCapsThePayload(boolean oversized) throws Exception {
        var client = mock(IMqttAsyncClient.class);
        var token = mock(IMqttDeliveryToken.class);
        var bytes = ArgumentCaptor.forClass(byte[].class);
        when(client.publish(eq("fleet/v1/vehicle-1/clip/response"), bytes.capture(), eq(1), eq(false))).thenReturn(token);
        var reply = new ClipReply("vehicle-1", "call-1", "status", 200,
                Map.of("state", oversized ? "X".repeat(ClipReply.MAX_BYTES) : "VERIFYING"));
        new ClipMqttReplyProducer(new SimpleMeterRegistry()).send(client, reply);
        verify(token).waitForCompletion(10_000);
        var value = ClipJson.MAPPER.readTree(bytes.getValue());
        assertThat(value.get("correlation_id").asString()).isEqualTo("call-1");
        assertThat(value.get("operation").asString()).isEqualTo("status");
        assertThat(value.get("status").asInt()).isEqualTo(oversized ? 413 : 200);
        if (oversized) assertThat(value.at("/data/error").asString()).isEqualTo("response_too_large");
        else assertThat(value.at("/data/state").asString()).isEqualTo("VERIFYING");
    }
}
