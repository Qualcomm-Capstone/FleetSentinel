package io.fleetsentinel.api.live.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

/** The wire contract for commands kept in the live outbox. */
public sealed interface LiveCommand permits LiveSyncCommand, LiveCommand.ExportRequest, LiveCommand.ExportAction {
    String commandId();
    String vehicleId();
    String type();
    long expiresAtMs();
    default String requestId() { return null; }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record ExportRequest(@JsonProperty("command_id") String commandId, @JsonProperty("vehicle_id") String vehicleId,
                         @JsonProperty("expires_at_ms") long expiresAtMs, @JsonProperty("start_us") long startUs,
                         @JsonProperty("end_us") long endUs, String mode, String camera,
                         @JsonProperty("previous_request_id") String previousRequestId) implements LiveCommand {
        public ExportRequest {
            if (startUs < 0 || endUs <= startUs || endUs - startUs > 60_000_000)
                throw new IllegalArgumentException("export window must be positive and at most 60 seconds");
            if (!"analysis".equals(mode) && !"video".equals(mode))
                throw new IllegalArgumentException("export mode must be video or analysis");
            LivePolicy.checkCamera(camera);
            if (previousRequestId != null) LivePolicy.identity(previousRequestId);
        }

        @Override @JsonProperty(value = "type", access = JsonProperty.Access.READ_ONLY)
        public String type() { return "raw_export_request"; }
        @Override public String requestId() { return commandId; }

        public boolean sameInterval(LiveCommand command) {
            return command instanceof ExportRequest other && vehicleId.equals(other.vehicleId)
                    && camera.equals(other.camera) && mode.equals(other.mode)
                    && startUs == other.startUs && endUs == other.endUs;
        }

        public boolean sameRequest(ExportRequest other) {
            return sameInterval(other) && Objects.equals(previousRequestId, other.previousRequestId);
        }
    }

    record ExportAction(String type, @JsonProperty("command_id") String commandId,
                        @JsonProperty("vehicle_id") String vehicleId, @JsonProperty("request_id") String requestId,
                        @JsonProperty("expires_at_ms") long expiresAtMs) implements LiveCommand {
        public ExportAction {
            if (!"raw_export_status".equals(type) && !"raw_export_retry".equals(type))
                throw new IllegalArgumentException("unsupported export action");
            LivePolicy.identity(requestId);
        }
    }
}
