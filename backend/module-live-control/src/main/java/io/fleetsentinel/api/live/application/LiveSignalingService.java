package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.api.live.signaling.IceServers;
import io.fleetsentinel.api.live.signaling.OfferExchange;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

@Slf4j
@RequiredArgsConstructor
public final class LiveSignalingService {
    private final LiveSessions sessions;
    private final LiveCommandDispatcher dispatcher;
    private final @Nullable IceServers ice;
    private final @Nullable OfferExchange exchange;

    public CompletableFuture<String> offer(String sid, String stream, String sdp) {
        if (exchange == null || ice == null) throw new LiveFailure(LiveFailure.Reason.NOT_FOUND);
        if (!sdp.startsWith("v=0") || sdp.length() > 32768) throw new IllegalArgumentException("invalid SDP");
        String vehicle = sessions.get(sid).vehicle();
        String peer = LiveSessions.token(24);
        // Reserve the offer before replacing a working peer. Capacity rejection must leave the DB untouched.
        var answer = exchange.register(peer, Map.of("sdp", sdp, "ice_servers", ice.issue()),
                () -> sessions.ownsExchange(sid, peer));
        try {
            synchronized (sessions.vehicleLock(vehicle)) {
                sessions.negotiate(sid, stream, peer, dispatcher::enqueue);
            }
        } catch (RuntimeException | Error failure) {
            answer.cancel(false);
            throw failure;
        }
        answer.whenComplete((value, failure) -> {
            if (failure == null) return;
            synchronized (sessions.vehicleLock(vehicle)) {
                try {
                    // An expired offer must not undo a newer negotiation or a successful answer.
                    if (sessions.cancelOffer(sid, peer)) dispatcher.enqueue(vehicle);
                } catch (RuntimeException error) {
                    log.warn("Cannot clear cancelled offer for {} ({})", vehicle, error.getClass().getSimpleName());
                }
            }
        });
        return answer;
    }
}
