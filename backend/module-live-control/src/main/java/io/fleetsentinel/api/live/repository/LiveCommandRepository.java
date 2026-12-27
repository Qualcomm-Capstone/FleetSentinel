package io.fleetsentinel.api.live.repository;

import io.fleetsentinel.api.live.model.LiveCommand;
import io.fleetsentinel.api.live.model.LiveSyncCommand;
import io.fleetsentinel.api.live.model.PendingCommand;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

/** PostgreSQL outbox. Serialization and publication belong to the command service. */
@RequiredArgsConstructor
public final class LiveCommandRepository {
    private final JdbcTemplate db;

    public record StoredCommand(String owner, String kind, String payload, String report) {}

    private static final RowMapper<StoredCommand> COMMAND = (rs, index) -> new StoredCommand(
            rs.getString("owner_id"), rs.getString("kind"), rs.getString("desired"), rs.getString("reported"));

    public void forEachLatestSync(BiConsumer<String, String> consumer) {
        db.query("""
                SELECT DISTINCT ON (vehicle) vehicle, desired
                FROM live_commands WHERE kind = 'live_sync'
                ORDER BY vehicle, live_version DESC
                """, rs -> {
            consumer.accept(rs.getString("vehicle"), rs.getString("desired"));
        });
    }

    public boolean insert(LiveCommand command, String owner, String payload) {
        Long version = command instanceof LiveSyncCommand sync ? sync.version() : null;
        return db.update("""
                INSERT INTO live_commands
                  (id, vehicle, kind, live_version, owner_id, request_id, expires_ms, desired)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO NOTHING
                """, command.commandId(), command.vehicleId(), command.type(), version, owner, command.requestId(),
                command.expiresAtMs(), payload) == 1;
    }

    public void deleteOlderSyncs(String vehicle, long version) {
        db.update("DELETE FROM live_commands WHERE vehicle=? AND kind='live_sync' AND live_version<?",
                vehicle, version);
    }

    public List<PendingCommand> pending(long nowMs, long cursor) {
        return db.query("""
                SELECT queued, vehicle, desired FROM live_commands
                WHERE reported IS NULL AND expires_ms > ? AND queued > ? ORDER BY queued LIMIT 64
                """, (rs, i) -> new PendingCommand(rs.getLong("queued"), rs.getString("vehicle"),
                        rs.getString("desired")), nowMs, cursor);
    }

    public boolean recordReport(String id, String vehicle, String requestId, String report, boolean completed) {
        return db.update("""
                UPDATE live_commands SET reported = ?, completed = ?
                WHERE id = ? AND vehicle = ? AND reported IS NULL AND (CAST(? AS text) IS NULL OR request_id = ?)
                """, report, completed, id, vehicle, requestId, requestId) == 1;
    }

    public Optional<StoredCommand> find(String id) {
        return db.query("SELECT * FROM live_commands WHERE id = ?", COMMAND, id).stream().findFirst();
    }

    public Optional<StoredCommand> latestRetry(String requestId, String owner) {
        return db.query("""
                SELECT * FROM live_commands WHERE request_id = ? AND owner_id = ? AND kind = 'raw_export_retry'
                ORDER BY queued DESC LIMIT 1
                """, COMMAND, requestId, owner).stream().findFirst();
    }

    public Optional<String> completedReport(String requestId, String owner) {
        return db.queryForList("""
                SELECT reported FROM live_commands WHERE request_id = ? AND owner_id = ? AND completed
                ORDER BY queued DESC LIMIT 1
                """, String.class, requestId, owner).stream().findFirst();
    }

    public void lockExportRequest(String requestId, String owner) {
        db.queryForObject("""
                SELECT id FROM live_commands WHERE id = ? AND owner_id = ? AND kind = 'raw_export_request'
                FOR UPDATE
                """, String.class, requestId, owner);
    }

    public void deleteExpiredPolls(String requestId, String owner, long nowMs) {
        db.update("""
                DELETE FROM live_commands WHERE request_id = ? AND owner_id = ? AND kind = 'raw_export_status'
                    AND reported IS NULL AND expires_ms <= ?
                """, requestId, owner, nowMs);
    }

    public void discardSupersededPolls(String requestId, String owner) {
        db.update("""
                DELETE FROM live_commands WHERE request_id = ? AND owner_id = ? AND kind = 'raw_export_status'
                    AND NOT completed
                """, requestId, owner);
    }

    public boolean consumePoll(String id) {
        return db.update("""
                DELETE FROM live_commands WHERE id = ? AND kind = 'raw_export_status'
                    AND reported IS NOT NULL AND NOT completed
                """, id) == 1;
    }

    public Optional<StoredCommand> latestStatus(String requestId, String owner) {
        return db.query("""
                SELECT * FROM live_commands WHERE request_id = ? AND owner_id = ?
                    AND (completed OR kind = 'raw_export_status')
                ORDER BY completed DESC, queued DESC LIMIT 1
                """, COMMAND, requestId, owner).stream().findFirst();
    }
}
