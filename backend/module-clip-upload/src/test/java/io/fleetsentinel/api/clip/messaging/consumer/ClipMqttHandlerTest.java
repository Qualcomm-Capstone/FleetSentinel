package io.fleetsentinel.api.clip.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import io.fleetsentinel.api.clip.application.ClipUploadService;
import io.fleetsentinel.api.clip.dto.ClipApi;
import io.fleetsentinel.api.clip.model.ClipConflict;
import io.fleetsentinel.api.clip.model.ClipState;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class ClipMqttHandlerTest {
    private static final String TOPIC = "fleet/v1/vehicle-1/clip/request";
    private final ClipUploadService uploads = mock(ClipUploadService.class);
    private final ClipMqttHandler handler = new ClipMqttHandler(uploads);

    private byte[] wire(String operation, String body) {
        return ("{\"version\":1,\"correlation_id\":\"call-1\",\"operation\":\"" + operation
                + "\",\"job_id\":\"job-1\",\"body\":" + body + "}").getBytes(StandardCharsets.UTF_8);
    }

    @Test void topicIdentityScopesJobAndErrorsRemainCorrelated() {
        when(uploads.status("vehicle-1", "job-1")).thenThrow(new ClipUploadService.NotFound());
        var response = handler.handle(TOPIC, wire("status", "{\"vehicle_id\":\"forged\"}")).orElseThrow();
        assertThat(response.vehicle()).isEqualTo("vehicle-1");
        assertThat(response.correlationId()).isEqualTo("call-1");
        assertThat(response.status()).isEqualTo(404);
        verify(uploads).status("vehicle-1", "job-1");
    }

    @Test void invalidTopicsAndMalformedRequestsNeverReachService() {
        assertThat(handler.handle("fleet/v1/vehicle-1/clip/response", wire("status", "{}"))).isEmpty();
        assertThat(handler.handle(TOPIC, "{}".getBytes())).isEmpty();
        verifyNoInteractions(uploads);
    }

    @Test void completeUsesTheAcceptedGenerationAndDoesNotClaimKafkaCompletion() {
        var request = new ClipApi.Complete("generation-1", List.of(new ClipApi.Part(1, "tag")));
        var view = new ClipApi.View("job-1", ClipState.VERIFYING, request.uploadId(), "s3://bucket/clip",
                3, "0".repeat(64), 16777216, null);
        when(uploads.complete("vehicle-1", "job-1", request)).thenReturn(view);
        var response = handler.handle(TOPIC,
                wire("complete", "{\"upload_id\":\"generation-1\",\"parts\":[{\"part_number\":1,\"etag\":\"tag\"}]}")).orElseThrow();
        assertThat(response.data()).isEqualTo(view);
        verify(uploads).complete("vehicle-1", "job-1", request);
    }

    @Test void stateConflictRemainsDistinctFromInvalidInput() {
        when(uploads.cancel("vehicle-1", "job-1")).thenThrow(new ClipConflict("already verifying"));
        assertThat(handler.handle(TOPIC, wire("cancel", "{}")).orElseThrow().status()).isEqualTo(409);
        assertThat(handler.handle(TOPIC, wire("cancel", "[]")).orElseThrow().status()).isEqualTo(400);
    }
}
