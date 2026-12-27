package io.fleetsentinel.api.live.repository;

import io.fleetsentinel.api.live.model.ViewerLease;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

/** PostgreSQL persistence for viewers, their shared channels and per-vehicle command versions. */
@RequiredArgsConstructor
public final class LiveSessionRepository {
    private final JdbcTemplate db;

    public record Viewer(String id, String vehicle, String camera, long startedMs, ViewerLease lease,
                         String ended, long mutationVersion, String generation, boolean relay) {}

    public record Channel(String camera, String generation, String publishToken, boolean relay, int viewers, List<String> peerIds) {
        public int peers() { return peerIds.size(); }
    }

    private static final RowMapper<Viewer> VIEWER = (rs, index) -> {
        var lease = new ViewerLease(rs.getLong("expires_ms"), rs.getLong("present_until_ms"),
                rs.getLong("connect_until_ms"), rs.getObject("first_frame_ms", Long.class));
        return new Viewer(rs.getString("id"), rs.getString("vehicle"), rs.getString("camera"),
                rs.getLong("started_ms"), lease, rs.getString("ended"), rs.getLong("mutation_version"),
                rs.getString("generation"), rs.getBoolean("relay"));
    };

    // End all due leases atomically. A hard expiry takes precedence over either connection deadline.
    public int expireViewers(long now) {
        return db.update("""
                UPDATE live_viewers SET ended=CASE
                    WHEN expires_ms<=? THEN 'EXPIRED'
                    WHEN first_frame_ms IS NULL AND connect_until_ms<=? AND connect_until_ms<=present_until_ms
                        THEN 'START_TIMEOUT'
                    ELSE 'DISCONNECTED' END
                WHERE ended IS NULL AND (expires_ms<=? OR present_until_ms<=?
                    OR (first_frame_ms IS NULL AND connect_until_ms<=?))
                """, now, now, now, now, now);
    }

    public Long nextExpiryMs() {
        return db.queryForObject("""
                SELECT MIN(LEAST(expires_ms, present_until_ms,
                           CASE WHEN first_frame_ms IS NULL THEN connect_until_ms END))
                FROM live_viewers WHERE ended IS NULL
                """, Long.class);
    }

    public void insertViewer(String id, String vehicle, String camera, long startedMs, ViewerLease lease) {
        db.update("""
                INSERT INTO live_viewers
                    (id, vehicle, camera, started_ms, expires_ms, present_until_ms, connect_until_ms, first_frame_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, id, vehicle, camera, startedMs, lease.expiresMs(), lease.presentUntilMs(), lease.connectUntilMs(),
                lease.firstFrameMs());
    }

    public Optional<Viewer> findViewer(String id) {
        return db.query("""
                SELECT v.id, v.vehicle, v.camera, v.started_ms, v.expires_ms, v.present_until_ms, v.ended,
                       v.first_frame_ms, v.connect_until_ms, v.mutation_version, c.generation, c.relay
                FROM live_viewers v LEFT JOIN live_channels c ON v.vehicle=c.vehicle AND v.camera=c.camera
                WHERE v.id=?
                """, VIEWER, id).stream().findFirst();
    }

    public void updateViewer(String id, String camera, ViewerLease lease, Long mutationVersion, boolean clearPeer) {
        db.update("""
                UPDATE live_viewers SET camera=?, present_until_ms=?, expires_ms=?, first_frame_ms=?,
                    connect_until_ms=?, mutation_version=COALESCE(?, mutation_version),
                    peer=CASE WHEN ? THEN NULL ELSE peer END WHERE id=?
                """, camera, lease.presentUntilMs(), lease.expiresMs(), lease.firstFrameMs(), lease.connectUntilMs(),
                mutationVersion, clearPeer, id);
    }

    public boolean stopViewer(String id) {
        return db.update("UPDATE live_viewers SET ended='STOPPED' WHERE id=? AND ended IS NULL", id) == 1;
    }

    public void removeUnusedChannels() {
        db.update("""
                DELETE FROM live_channels WHERE NOT EXISTS (
                    SELECT 1 FROM live_viewers v WHERE v.vehicle=live_channels.vehicle
                    AND v.camera=live_channels.camera AND v.ended IS NULL)
                """);
    }

    public void ensureChannel(String vehicle, String camera, String generation, String publishToken, boolean relay) {
        db.update("""
                INSERT INTO live_channels(vehicle, camera, generation, publish_token, relay)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT (vehicle, camera) DO NOTHING
                """, vehicle, camera, generation, publishToken, relay);
    }

    public List<Channel> channels(String vehicle) {
        return db.query("""
                SELECT c.camera, c.generation, c.publish_token, c.relay, COUNT(*) AS viewers,
                       COALESCE(array_agg(v.peer ORDER BY v.started_ms, v.id)
                                FILTER (WHERE v.peer IS NOT NULL), '{}'::varchar[]) AS peers
                FROM live_channels c JOIN live_viewers v ON c.vehicle=v.vehicle AND c.camera=v.camera
                WHERE c.vehicle=? AND v.ended IS NULL
                GROUP BY c.camera, c.generation, c.publish_token, c.relay ORDER BY c.camera
                """, (rs, index) -> new Channel(rs.getString("camera"), rs.getString("generation"),
                rs.getString("publish_token"), rs.getBoolean("relay"), rs.getInt("viewers"),
                List.of((String[]) rs.getArray("peers").getArray())),
                vehicle);
    }

    public void enableRelay(String vehicle, String camera) {
        db.update("UPDATE live_channels SET relay=TRUE WHERE vehicle=? AND camera=?", vehicle, camera);
    }

    public boolean clearPeer(String id, String peer) {
        return db.update("UPDATE live_viewers SET peer=NULL WHERE id=? AND peer=? AND ended IS NULL",
                id, peer) == 1;
    }

    public void setPeer(String id, String peer) {
        db.update("UPDATE live_viewers SET peer=? WHERE id=?", peer, id);
    }

    public boolean ownsPeer(String id, String peer) {
        return db.queryForObject("SELECT COUNT(*) FROM live_viewers WHERE id=? AND peer=? AND ended IS NULL",
                Integer.class, id, peer) == 1;
    }

    public boolean clearPeer(String id) {
        return db.update("UPDATE live_viewers SET peer=NULL WHERE id=? AND peer IS NOT NULL", id) == 1;
    }

    public List<String> activeVehicles() {
        return db.queryForList("SELECT DISTINCT vehicle FROM live_viewers WHERE ended IS NULL", String.class);
    }

    public long nextVersion(String vehicle, long minimum) {
        return db.queryForObject("""
                INSERT INTO live_versions(vehicle, version) VALUES (?, ?)
                ON CONFLICT (vehicle) DO UPDATE
                SET version = GREATEST(live_versions.version + 1, EXCLUDED.version)
                RETURNING version
                """, Long.class, vehicle, minimum);
    }

    public Optional<String> publishToken(String vehicle, String camera, String generation, boolean allowDirect) {
        return db.queryForList("""
                SELECT publish_token FROM live_channels WHERE vehicle=? AND camera=? AND generation=? AND (relay OR ?)
                """, String.class, vehicle, camera, generation, allowDirect).stream().findFirst();
    }
}
