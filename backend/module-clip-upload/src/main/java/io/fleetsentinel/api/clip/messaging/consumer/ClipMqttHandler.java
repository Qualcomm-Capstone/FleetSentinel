package io.fleetsentinel.api.clip.messaging.consumer;

import io.fleetsentinel.api.clip.application.ClipUploadService;
import io.fleetsentinel.api.clip.dto.ClipApi;
import io.fleetsentinel.api.clip.dto.ClipJson;
import io.fleetsentinel.api.clip.dto.ClipReply;
import io.fleetsentinel.api.clip.model.ClipConflict;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Vehicle identity comes only from the broker's mTLS/CN-bound topic ACL. */
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
public class ClipMqttHandler {
    private static final Pattern TOPIC = Pattern.compile("fleet/v1/([a-zA-Z0-9_-]{1,80})/clip/request");
    private final ClipUploadService uploads;

    Optional<ClipReply> handle(String topic, byte[] payload) {
        var match = TOPIC.matcher(topic);
        if (!match.matches()) return Optional.empty();
        String correlation, operation;
        tools.jackson.databind.JsonNode value;
        try {
            value = ClipJson.MAPPER.readTree(payload);
            if (value == null || !value.isObject() || !value.path("version").isIntegralNumber()
                    || value.path("version").asInt() != 1) return Optional.empty();
            correlation = value.path("correlation_id").asString();
            operation = value.path("operation").asString();
            if (!correlation.matches("[a-zA-Z0-9_-]{1,80}") || !operation.matches("[a-z_]{1,20}"))
                return Optional.empty();
        } catch (RuntimeException e) { return Optional.empty(); }
        String vehicle = match.group(1);
        int status = 200;
        Object data;
        try {
            var body = value.path("body");
            ClipApi.require(body.isObject(), "body must be an object");
            String id = value.path("job_id").asString("");
            if (!operation.equals("create")) ClipApi.require(id.matches("[a-zA-Z0-9_-]{1,80}"), "invalid job_id");
            data = switch (operation) {
                case "create" -> uploads.create(vehicle, ClipJson.MAPPER.treeToValue(body, ClipApi.Create.class));
                case "status" -> uploads.status(vehicle, id);
                case "part_urls" -> uploads.partUrls(vehicle, id, ClipJson.MAPPER.treeToValue(body, ClipApi.UrlRequest.class));
                case "complete" -> uploads.complete(vehicle, id, ClipJson.MAPPER.treeToValue(body, ClipApi.Complete.class));
                case "cancel" -> uploads.cancel(vehicle, id);
                default -> throw new IllegalArgumentException("unsupported operation");
            };
        } catch (ClipUploadService.NotFound e) {
            status = 404; data = Map.of("error", "operation_rejected");
        } catch (ClipConflict e) {
            status = 409; data = Map.of("error", "operation_rejected");
        } catch (IllegalArgumentException | tools.jackson.core.JacksonException e) {
            status = 400; data = Map.of("error", "invalid_request");
        } catch (RuntimeException e) {
            status = 503; data = Map.of("error", "temporarily_unavailable");
        }
        return Optional.of(new ClipReply(vehicle, correlation, operation, status, data));
    }
}
