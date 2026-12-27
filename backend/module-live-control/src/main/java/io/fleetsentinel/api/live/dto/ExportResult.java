package io.fleetsentinel.api.live.dto;

import java.util.Map;

/** A pending vehicle reply is distinct from a known export state (which may itself be REQUESTED). */
public record ExportResult(boolean pending, Map<?, ?> body) {
    public static ExportResult awaiting(Map<?, ?> body) {
        return new ExportResult(true, body);
    }

    public static ExportResult known(Map<?, ?> body) {
        return new ExportResult(false, body);
    }
}
