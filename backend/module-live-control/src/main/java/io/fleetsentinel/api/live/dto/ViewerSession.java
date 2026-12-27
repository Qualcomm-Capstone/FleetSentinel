package io.fleetsentinel.api.live.dto;

import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import java.util.List;
import java.util.Map;

/** The public session never includes the publisher token or the vehicle's negotiation capability. */
public record ViewerSession(
        String id, String vehicle, String camera,
        @JsonProperty("started_ms") long startedMs,
        @JsonProperty("expires_ms") long expiresMs,
        @JsonProperty("present_until_ms") long presentUntilMs,
        String ended,
        @JsonProperty("first_frame_ms") Long firstFrameMs,
        @JsonProperty("connect_until_ms") long connectUntilMs,
        @JsonProperty("mutation_version") long mutationVersion,
        @JsonProperty("server_ms") long serverMs,
        @JsonInclude(NON_NULL) String route,
        @JsonInclude(NON_NULL) String stream) {

    public record Details(
            @JsonUnwrapped ViewerSession session,
            List<String> cameras,
            @JsonInclude(NON_NULL) @JsonProperty("ice_servers") List<Map<String, String>> iceServers,
            @JsonInclude(NON_NULL) @JsonProperty("shared_camera") Boolean sharedCamera,
            @JsonInclude(NON_NULL) @JsonProperty("whep_url") String whepUrl,
            Map<?, ?> edge) {}
}
