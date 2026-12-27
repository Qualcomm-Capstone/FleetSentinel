package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.model.LiveCommand;
import io.fleetsentinel.api.live.model.LiveCommand.ExportAction;
import io.fleetsentinel.api.live.model.LiveCommand.ExportRequest;
import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.api.live.model.LivePolicy;
import io.fleetsentinel.api.live.model.LiveSyncCommand;
import io.fleetsentinel.api.live.model.PendingCommand;
import io.fleetsentinel.api.live.repository.LiveCommandRepository;
import io.fleetsentinel.api.live.repository.LiveCommandRepository.StoredCommand;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/** Durable MQTT outbox shared by live camera demand and viewer-owned exports. */
@RequiredArgsConstructor
public final class LiveCommands {
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};
    private final LiveCommandRepository repository;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final Map<String, BlockingQueue<Map<String, Object>>> waiting = new ConcurrentHashMap<>();

    record Saved(String owner, LiveCommand command, Map<String, Object> report) {}

    Set<String> activeTargets() {
        var vehicles = new HashSet<String>();
        repository.forEachLatestSync((vehicle, payload) -> {
            if (!json.readValue(payload, LiveSyncCommand.class).channels().isEmpty()) vehicles.add(vehicle);
        });
        return vehicles;
    }

    void submit(LiveSyncCommand command, long nowMs) {
        submit(command, nowMs, null);
    }

    void submit(LiveCommand command, long nowMs, String owner) {
        LivePolicy.identity(command.commandId());
        LivePolicy.identity(command.vehicleId());
        if (command.requestId() != null) LivePolicy.identity(owner);
        if (command.expiresAtMs() <= nowMs || command.expiresAtMs() > nowMs + 300_000)
            throw new IllegalArgumentException("command must expire within five minutes");
        String wire = json.writeValueAsString(command);
        if (wire.getBytes(StandardCharsets.UTF_8).length > 8192)
            throw new IllegalArgumentException("command too large");
        if ("raw_export_retry".equals(command.type())) {
            transactions.executeWithoutResult(tx -> {
                repository.lockExportRequest(command.requestId(), owner);
                if (insert(command, owner, wire)) repository.discardSupersededPolls(command.requestId(), owner);
            });
        } else if (command instanceof LiveSyncCommand sync) {
            transactions.executeWithoutResult(tx -> {
                if (insert(sync, owner, wire)) repository.deleteOlderSyncs(sync.vehicleId(), sync.version());
            });
        } else {
            insert(command, owner, wire);
        }
    }

    // The primary key arbitrates concurrent saves. A retransmission keeps the first deadline.
    private boolean insert(LiveCommand command, String owner, String wire) {
        if (repository.insert(command, owner, wire)) return true;
        var saved = find(command.commandId());
        if (saved != null && !Objects.equals(saved.owner(), owner)) throw new LiveFailure(LiveFailure.Reason.NOT_FOUND);
        if (saved == null || !sameCommand(command, saved.command()))
            throw new IllegalArgumentException("command id already used");
        return false;
    }

    private static boolean sameCommand(LiveCommand command, LiveCommand saved) {
        return switch (command) {
            case ExportRequest request -> saved instanceof ExportRequest original && request.sameRequest(original);
            case ExportAction action -> saved instanceof ExportAction previous && action.type().equals(previous.type())
                    && action.vehicleId().equals(previous.vehicleId()) && action.requestId().equals(previous.requestId());
            case LiveSyncCommand sync -> sync.equals(saved);
        };
    }

    List<PendingCommand> pending(long nowMs) {
        return pending(nowMs, 0);
    }

    List<PendingCommand> pending(long nowMs, long cursor) {
        return repository.pending(nowMs, cursor);
    }

    boolean report(String vehicleId, Map<String, Object> result) {
        if (result == null || !(result.get("status") instanceof String status)
                || !List.of("applied", "rejected", "expired").contains(status)
                || !(result.get("vehicle_id") instanceof String vehicle)
                || !(result.get("command_id") instanceof String id)
                || !vehicle.equals(vehicleId)) return false;

        Map<?, ?> export = result.get("export") instanceof Map<?, ?> value ? value : Map.of();
        Object requestId = export.get("request_id");
        if (requestId != null && !(requestId instanceof String)) return false;
        boolean completed = completed(result);
        if (completed && requestId == null) return false;
        if (!repository.recordReport(id, vehicle, (String) requestId, json.writeValueAsString(result), completed))
            return false;
        var listener = waiting.get(id);
        if (listener != null) listener.offer(result);
        return true;
    }

    private static boolean completed(Map<String, Object> result) {
        return "applied".equals(result.get("status")) && result.get("export") instanceof Map<?, ?> export
                && "COMPLETED".equals(export.get("state"));
    }

    Saved find(String id) {
        return repository.find(id).map(this::decode).orElse(null);
    }

    Saved latestRetry(String requestId, String owner) {
        return repository.latestRetry(requestId, owner).map(this::decode).orElse(null);
    }

    Map<?, ?> completedExport(String requestId, String owner) {
        var report = repository.completedReport(requestId, owner);
        if (report.isEmpty()) return null;
        Object export = json.readValue(report.get(), OBJECT).get("export");
        return export instanceof Map<?, ?> result ? result : null;
    }

    private Saved decode(StoredCommand stored) {
        LiveCommand command = switch (stored.kind()) {
            case "live_sync" -> json.readValue(stored.payload(), LiveSyncCommand.class);
            case "raw_export_request" -> json.readValue(stored.payload(), ExportRequest.class);
            default -> json.readValue(stored.payload(), ExportAction.class);
        };
        return new Saved(stored.owner(), command,
                stored.report() == null ? null : json.readValue(stored.report(), OBJECT));
    }

    Map<String, Object> queryStatus(ExportAction command, long nowMs, String owner, Runnable dispatch) {
        String id = command.commandId();
        var reply = new ArrayBlockingQueue<Map<String, Object>>(1);
        waiting.put(id, reply);
        try {
            var existing = transactions.execute(tx -> reserveStatus(command, nowMs, owner));
            if (existing != null) return consume(existing.command().commandId(), existing.report());
            dispatch.run();
            return consume(id, reply.poll(2, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        } finally {
            waiting.remove(id, reply);
        }
    }

    // The original waiter and a concurrent status call can both see a reply. Delete it once.
    private Map<String, Object> consume(String id, Map<String, Object> report) {
        if (report == null || completed(report)) return report;
        return repository.consumePoll(id) ? report : null;
    }

    // A late reply is still useful after the HTTP wait ends. Only expire unanswered polls.
    private Saved reserveStatus(ExportAction command, long nowMs, String owner) {
        String requestId = command.requestId();
        repository.lockExportRequest(requestId, owner);
        repository.deleteExpiredPolls(requestId, owner, nowMs);
        var existing = repository.latestStatus(requestId, owner).map(this::decode);
        if (existing.isPresent()) return existing.get();
        submit(command, nowMs, owner);
        return null;
    }
}
