package io.fleetsentinel.api.live.application;

import static io.fleetsentinel.api.live.model.LivePolicy.*;
import static java.nio.charset.StandardCharsets.UTF_8;

import io.fleetsentinel.api.live.dto.ViewerSession;
import io.fleetsentinel.api.live.model.LiveSyncCommand;
import io.fleetsentinel.api.live.model.ViewerLease;
import io.fleetsentinel.api.live.repository.LiveSessionRepository.Channel;
import io.fleetsentinel.api.live.repository.LiveSessionRepository.Viewer;
import io.fleetsentinel.api.live.repository.LiveSessionRepository;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import org.springframework.transaction.support.TransactionTemplate;

/** Single-owner durable viewer leases. A camera generation lasts until its last viewer leaves. */
public final class LiveSessions {
    private static final long VIEW_MS = 600_000, PRESENCE_MS = 20_000, CONNECT_MS = 30_000, EDGE_LEASE_MS = 30_000;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final LiveSessionRepository repository;
    private final TransactionTemplate transactions;
    private final Clock clock;
    private final boolean direct;
    private final int uplinkBps;
    private final int streamBps;
    private final AtomicLong nextExpiryMs = new AtomicLong(Long.MIN_VALUE);
    private final ReentrantReadWriteLock leases = new ReentrantReadWriteLock();
    // Bounded stripes keep an entire change and its snapshot in order without retaining vehicle IDs.
    private final Object[] vehicles = new Object[256];

    public LiveSessions(LiveSessionRepository repository, TransactionTemplate transactions, Clock clock,
                        boolean direct, int uplinkBps, int streamBps) {
        checkBitrates(uplinkBps, streamBps);
        Arrays.setAll(vehicles, i -> new Object());
        this.repository = repository;
        this.transactions = transactions;
        this.clock = clock;
        this.direct = direct;
        this.uplinkBps = uplinkBps;
        this.streamBps = streamBps;
    }

    List<String> cameras() {
        return CAMERAS;
    }

    static String token(int size) {
        byte[] bytes = new byte[size];
        RANDOM.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    Object vehicleLock(String vehicle) {
        return vehicles[Math.floorMod(identity(vehicle).hashCode(), vehicles.length)];
    }

    // Normal operations run concurrently. Only a due lease sweep needs exclusive access.
    private <T> T withLeases(LongFunction<T> operation) {
        long now = clock.millis();
        if (now >= nextExpiryMs.get()) {
            leases.writeLock().lock();
            try {
                if (now >= nextExpiryMs.get()) nextExpiryMs.set(transactions.execute(status -> expire(now)));
            } finally {
                leases.writeLock().unlock();
            }
        }
        leases.readLock().lock();
        try {
            return transactions.execute(status -> operation.apply(now));
        } finally {
            leases.readLock().unlock();
        }
    }

    private long expire(long now) {
        if (repository.expireViewers(now) > 0) repository.removeUnusedChannels();
        Long deadline = repository.nextExpiryMs();
        return deadline == null ? Long.MAX_VALUE : deadline;
    }

    long remainingMs(ViewerSession viewer) {
        long deadline = Math.min(viewer.expiresMs(), viewer.presentUntilMs());
        if (viewer.firstFrameMs() == null) deadline = Math.min(deadline, viewer.connectUntilMs());
        return deadline - clock.millis();
    }

    ViewerSession start(String vehicle, String camera) {
        identity(vehicle);
        checkCamera(camera);
        return withLeases(now -> {
            nextExpiryMs.accumulateAndGet(now + PRESENCE_MS, Math::min);
            String id = token(24);
            var lease = new ViewerLease(now + VIEW_MS, now + PRESENCE_MS, now + CONNECT_MS, null);
            repository.insertViewer(id, vehicle, camera, now, lease);
            admit(vehicle, camera);
            return view(viewer(id), now);
        });
    }

    ViewerSession get(String sid) {
        return withLeases(now -> view(viewer(sid), now));
    }

    private Viewer viewer(String sid) {
        return repository.findViewer(sid).orElseThrow(() -> new IllegalArgumentException("unknown viewer session"));
    }

    private ViewerSession view(Viewer viewer, long now) {
        var lease = viewer.lease();
        boolean active = viewer.ended() == null;
        return new ViewerSession(viewer.id(), viewer.vehicle(), viewer.camera(), viewer.startedMs(),
                lease.expiresMs(), lease.presentUntilMs(), viewer.ended(), lease.firstFrameMs(),
                lease.connectUntilMs(), viewer.mutationVersion(), now, active ? route(viewer) : null,
                active ? stream(viewer.vehicle(), viewer.camera(), viewer.generation()) : null);
    }

    private String route(Viewer viewer) {
        return !direct || viewer.relay() ? "mediamtx" : "peer";
    }

    private boolean matches(Viewer viewer, String route, String stream) {
        return viewer.ended() == null && route.equals(route(viewer))
                && stream(viewer.vehicle(), viewer.camera(), viewer.generation()).equals(stream);
    }

    ViewerSession change(String sid, String camera, boolean renew, boolean frameReceived, Long mutationVersion) {
        return withLeases(now -> {
            var current = viewer(sid);
            if (current.ended() != null) throw new IllegalArgumentException("viewer session has ended");
            if (mutationVersion != null) {
                if (mutationVersion <= 0 || mutationVersion > 9_007_199_254_740_991L)
                    throw new IllegalArgumentException("invalid viewer mutation version");
                if (mutationVersion <= current.mutationVersion()) return view(current, now);
            }
            String target = camera == null ? current.camera() : camera;
            checkCamera(target);
            boolean switched = !target.equals(current.camera());
            var lease = current.lease();
            Long firstFrame = lease.firstFrameMs();
            if (switched) firstFrame = null;
            else if (firstFrame == null && frameReceived) firstFrame = now;
            nextExpiryMs.accumulateAndGet(now + PRESENCE_MS, Math::min);
            var updated = new ViewerLease(renew ? now + VIEW_MS : lease.expiresMs(), now + PRESENCE_MS,
                    switched ? now + CONNECT_MS : lease.connectUntilMs(), firstFrame);
            repository.updateViewer(sid, target, updated, mutationVersion, switched);
            if (switched) {
                repository.removeUnusedChannels();
                admit(current.vehicle(), target);
            }
            return view(viewer(sid), now);
        });
    }

    ViewerSession stop(String sid) {
        return withLeases(now -> {
            if (repository.stopViewer(sid)) repository.removeUnusedChannels();
            return view(viewer(sid), now);
        });
    }

    private static String stream(String vehicle, String camera, String generation) {
        return "live/" + vehicle + "/" + camera + "/" + generation;
    }

    private static int outputs(Channel channel) {
        // Until each old peer receives its first WHEP frame, reserve room for it alongside WHIP.
        return channel.relay() ? 1 + channel.peers() : channel.viewers();
    }

    private void admit(String vehicle, String camera) {
        repository.ensureChannel(vehicle, camera, token(16), token(24), !direct);
        if (!direct) return;
        var groups = repository.channels(vehicle);
        long outputs = groups.stream().mapToLong(LiveSessions::outputs).sum();
        if (outputs * MIN_BPS > uplinkBps) throw new IllegalArgumentException("insufficient uplink for a new stream");
        var target = groups.stream().filter(c -> c.camera().equals(camera)).findFirst().orElseThrow();
        if (!target.relay() && target.viewers() > 1 && outputs * streamBps > uplinkBps)
            repository.enableRelay(vehicle, camera);
    }

    private static String peerTag(String peer) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(peer.getBytes(UTF_8));
            return HexFormat.of().formatHex(hash, 0, 12);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    boolean relieveCongestion(String vehicle, Object tags, String stream) {
        if (!direct || !(tags instanceof List<?> list)) return false;
        var affected = new HashSet<>(list);
        if (affected.size() < 2) return false;
        return withLeases(now -> {
            var groups = repository.channels(vehicle);
            if ((groups.stream().mapToLong(LiveSessions::outputs).sum() + 1) * MIN_BPS > uplinkBps) return false;
            groups.sort(Comparator.comparingInt(Channel::peers).reversed());
            for (var group : groups) {
                if (group.relay() || group.peers() < 2) continue;
                if (stream != null && !stream.equals(stream(vehicle, group.camera(), group.generation()))) continue;
                long congested = group.peerIds().stream().map(LiveSessions::peerTag)
                        .filter(affected::contains).count();
                if (congested >= 2) {
                    repository.enableRelay(vehicle, group.camera());
                    return true;
                }
            }
            return false;
        });
    }

    // A rejected outbox write rolls the peer replacement back in the same PostgreSQL transaction.
    void negotiate(String sid, String stream, String peer, Consumer<LiveSyncCommand> enqueue) {
        withLeases(now -> {
            var viewer = viewer(sid);
            if (!matches(viewer, "peer", stream)) throw new IllegalArgumentException("stale peer negotiation");
            repository.setPeer(sid, peer);
            enqueue.accept(command(viewer.vehicle(), now));
            return null;
        });
    }

    boolean cancelOffer(String sid, String peer) {
        return withLeases(now -> repository.clearPeer(sid, peer));
    }

    boolean ownsExchange(String sid, String peer) {
        return withLeases(now -> repository.ownsPeer(sid, peer));
    }

    boolean switchedToRelay(String sid, String stream) {
        return withLeases(now -> matches(viewer(sid), "mediamtx", stream) && repository.clearPeer(sid));
    }

    List<String> activeVehicles() {
        return withLeases(now -> repository.activeVehicles());
    }

    boolean shared(String vehicle, String stream) {
        return withLeases(now -> repository.channels(vehicle).stream().anyMatch(channel ->
                channel.viewers() >= 2 && stream(vehicle, channel.camera(), channel.generation()).equals(stream)));
    }

    LiveSyncCommand command(String vehicle) {
        identity(vehicle);
        return withLeases(now -> command(vehicle, now));
    }

    private LiveSyncCommand command(String vehicle, long now) {
        var targets = repository.channels(vehicle).stream().map(channel -> new LiveSyncCommand.Channel(
                channel.camera(), stream(vehicle, channel.camera(), channel.generation()), channel.viewers(),
                channel.publishToken(), direct ? channel.relay() : null, direct ? channel.peerIds() : null)).toList();
        // Preserve the edge high-water mark across same-millisecond updates and clock jumps.
        long version = repository.nextVersion(vehicle, Math.max(1L, now));
        return new LiveSyncCommand(token(16), vehicle, version, now + EDGE_LEASE_MS, targets, uplinkBps, streamBps);
    }

    boolean authorizeMedia(String action, String stream, String token) {
        if (token == null || token.length() != 48 || stream == null) return false;
        return withLeases(now -> {
            if ("read".equals(action)) {
                return repository.findViewer(token).filter(viewer -> matches(viewer, "mediamtx", stream)).isPresent();
            }
            if (!"publish".equals(action)) return false;
            String[] parts = stream.split("/", -1);
            if (parts.length != 4 || !"live".equals(parts[0])) return false;
            return repository.publishToken(parts[1], parts[2], parts[3], !direct)
                    .filter(expected -> MessageDigest.isEqual(expected.getBytes(UTF_8), token.getBytes(UTF_8))).isPresent();
        });
    }
}
