package io.fleetsentinel.api.clip.dto;

/** Vehicle identity is derived from the authenticated request topic. */
public record ClipReply(String vehicle, String correlationId, String operation, int status, Object data) {
    public static final int MAX_BYTES = 1024 * 1024;
}
