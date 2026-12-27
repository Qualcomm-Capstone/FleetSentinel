package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.client.MediaMtxClient;
import io.fleetsentinel.api.live.dto.LiveRequests.MediaAccess;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;

/** Revoke already established MediaMTX sessions when the capability is no longer valid. */
@RequiredArgsConstructor
public final class MediaSessions implements AutoCloseable {
    private record Access(String action, String path, String token) {}
    private final Map<String, Access> clients = new ConcurrentHashMap<>();
    private final LiveSessions sessions;
    private final MediaMtxClient client;

    public boolean authorize(MediaAccess request) {
        if (!sessions.authorizeMedia(request.action(), request.path(), request.token())) return false;
        String id = request.id();
        if (client.enabled() && id != null && id.matches("[a-zA-Z0-9_-]{1,128}"))
            clients.put(id, new Access(request.action(), request.path(), request.token()));
        return true;
    }

    @Scheduled(fixedDelay = 5000, scheduler = "liveScheduler")
    public void revoke() {
        for (var entry : clients.entrySet()) {
            Access access = entry.getValue();
            if (sessions.authorizeMedia(access.action(), access.path(), access.token())) continue;
            try {
                if (client.kick(entry.getKey())) clients.remove(entry.getKey(), access);
            } catch (IOException unavailable) {
                // Keep the revocation pending until the media server confirms it.
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @Override public void close() {
        client.close();
    }
}
