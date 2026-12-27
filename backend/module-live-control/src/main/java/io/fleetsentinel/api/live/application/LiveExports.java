package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.dto.ExportResult;
import io.fleetsentinel.api.live.dto.LiveRequests.Export;
import io.fleetsentinel.api.live.dto.LiveRequests.Retry;
import io.fleetsentinel.api.live.dto.ViewerSession;
import io.fleetsentinel.api.live.model.LiveCommand.ExportAction;
import io.fleetsentinel.api.live.model.LiveCommand.ExportRequest;
import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.api.live.model.LivePolicy;
import java.time.Clock;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import lombok.RequiredArgsConstructor;

/** Save and retry an observed interval, including after the viewer lease has ended. */
@RequiredArgsConstructor
public final class LiveExports {
    private static final long SAVE_TTL_MS = 300_000;
    private final LiveCommands commands;
    private final Clock clock;
    private final Runnable dispatch;

    public ExportResult request(ViewerSession viewer, Export body) {
        String owner = LivePolicy.identity(viewer.id());
        long now = clock.millis();
        var command = new ExportRequest(body.requestId(), viewer.vehicle(), now + SAVE_TTL_MS,
                body.startUs(), body.endUs(), body.mode(), body.camera() == null ? viewer.camera() : body.camera(),
                body.previousRequestId());
        if (command.previousRequestId() != null) {
            var previous = original(command.previousRequestId(), owner);
            if (!command.sameInterval(previous.command()))
                throw new IllegalArgumentException("manual re-request must preserve the original interval and camera");
        } else if (!command.camera().equals(viewer.camera()) && commands.find(command.commandId()) == null) {
            // A retransmission remains valid after a camera change. The outbox verifies its owner and fields.
            throw new IllegalArgumentException("export camera must match the viewed camera");
        }
        commands.submit(command, now, owner);
        dispatch.run();
        return ExportResult.awaiting(state(command.commandId(), "REQUESTED"));
    }

    public ExportResult retry(ViewerSession viewer, String requestId, Retry body) {
        String owner = LivePolicy.identity(viewer.id());
        original(requestId, owner);
        long now = clock.millis();
        commands.submit(new ExportAction("raw_export_retry", body.commandId(), viewer.vehicle(), requestId,
                now + SAVE_TTL_MS), now, owner);
        dispatch.run();
        return ExportResult.awaiting(state(requestId, "REQUESTED"));
    }

    private LiveCommands.Saved original(String requestId, String owner) {
        var saved = commands.find(requestId);
        if (saved == null || !owner.equals(saved.owner()) || !(saved.command() instanceof ExportRequest))
            throw new LiveFailure(LiveFailure.Reason.NOT_FOUND);
        return saved;
    }

    public ExportResult status(ViewerSession viewer, String requestId) {
        String owner = LivePolicy.identity(viewer.id());
        var request = original(requestId, owner);
        var completed = commands.completedExport(requestId, owner);
        if (completed != null) return ExportResult.known(completed);

        var retry = commands.latestRetry(requestId, owner);
        if (retry != null) {
            if (retry.report() == null) {
                if (retry.command().expiresAtMs() <= clock.millis())
                    return failure(requestId, "FAILED", "retry command expired; protected original retained");
                return ExportResult.known(state(requestId, "REQUESTED"));
            }
            if (!"applied".equals(retry.report().get("status")))
                return failure(requestId, "FAILED", retry.report().getOrDefault("reason", "retry rejected"));
        } else {
            if (request.report() == null)
                return ExportResult.known(state(requestId, request.command().expiresAtMs() <= clock.millis()
                        ? "EXPIRED" : "REQUESTED"));
            String status = (String) request.report().get("status");
            if (!"applied".equals(status))
                return failure(requestId, status.toUpperCase(Locale.ROOT), request.report().get("reason"));
        }

        long now = clock.millis();
        var poll = new ExportAction("raw_export_status", UUID.randomUUID().toString().replace("-", ""),
                viewer.vehicle(), requestId, now + 10_000);
        var report = commands.queryStatus(poll, now, owner, dispatch);
        if (report == null) return ExportResult.awaiting(state(requestId, "AWAITING_VEHICLE"));
        if (report.get("export") instanceof Map<?, ?> export) return ExportResult.known(export);
        return failure(requestId, "REJECTED", report.get("reason"));
    }

    private static Map<String, Object> state(String requestId, String state) {
        return Map.of("request_id", requestId, "state", state);
    }

    private static ExportResult failure(String requestId, String state, Object reason) {
        var body = new HashMap<>(state(requestId, state));
        body.put("error", reason);
        return ExportResult.known(body);
    }
}
