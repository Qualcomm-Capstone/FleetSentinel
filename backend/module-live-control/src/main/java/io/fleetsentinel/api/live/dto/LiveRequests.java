package io.fleetsentinel.api.live.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import java.util.Map;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/** Keep the wire types strict. In particular, JSON strings must never turn into boolean commands. */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class LiveRequests {
    public record Open(String vehicle, String camera) {
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static Open from(Map<String, Object> body) {
            return new Open(required(body, "vehicle"), LiveRequests.camera(body));
        }
    }

    public record Change(String camera, boolean renew, Long mutationVersion,
                         boolean frameReceived, String frameStream, String frameRoute) {
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static Change from(Map<String, Object> body) {
            Long version = body.get("mutation_version") == null ? null : integer(body, "mutation_version");
            return new Change(optional(body, "camera"), flag(body, "renew"), version,
                    flag(body, "frame_received"), optional(body, "frame_stream"), optional(body, "frame_route"));
        }
    }

    public record Offer(String stream, String sdp) {
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static Offer from(Map<String, Object> body) {
            return new Offer(required(body, "stream"), required(body, "sdp"));
        }
    }

    public record MediaAccess(String action, String path, String token, String id) {
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static MediaAccess from(Map<String, Object> body) {
            return new MediaAccess(optional(body, "action"), optional(body, "path"),
                    optional(body, "token"), optional(body, "id"));
        }
    }

    public record Export(String requestId, long startUs, long endUs, String mode,
                         String camera, String previousRequestId) {
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static Export from(Map<String, Object> body) {
            return new Export(required(body, "request_id"), integer(body, "start_us"), integer(body, "end_us"),
                    required(body, "mode"), LiveRequests.camera(body), optional(body, "previous_request_id"));
        }
    }

    public record Retry(String commandId) {
        @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
        public static Retry from(Map<String, Object> body) {
            return new Retry(required(body, "command_id"));
        }
    }

    private static String camera(Map<String, Object> body) {
        return body.containsKey("camera") ? required(body, "camera") : null;
    }

    private static boolean flag(Map<String, Object> body, String key) {
        if (body.getOrDefault(key, false) instanceof Boolean flag) return flag;
        throw new IllegalArgumentException(key + " must be a boolean");
    }

    private static long integer(Map<String, Object> body, String key) {
        Object value = body.get(key);
        if (value instanceof Integer number) return number;
        if (value instanceof Long number) return number;
        throw new IllegalArgumentException(key + " must be an integer");
    }

    private static String required(Map<String, Object> body, String key) {
        if (body.get(key) instanceof String value) return value;
        throw new IllegalArgumentException(key + " must be a string");
    }

    private static String optional(Map<String, Object> body, String key) {
        return body.get(key) == null ? null : required(body, key);
    }
}
