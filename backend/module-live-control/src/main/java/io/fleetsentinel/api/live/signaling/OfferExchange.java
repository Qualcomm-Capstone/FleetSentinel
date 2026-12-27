package io.fleetsentinel.api.live.signaling;

import static io.fleetsentinel.api.live.model.LiveFailure.Reason.*;

import io.fleetsentinel.api.live.model.LiveFailure;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

/** The local session owner registers offers. Each edge can answer once using its MQTT capability. */
@Service
@ConditionalOnProperty(prefix = "fleetsentinel.live", name = {"enabled", "direct"}, havingValue = "true")
public final class OfferExchange {
    private record Pending(Map<String, Object> offer, BooleanSupplier owned, CompletableFuture<String> answer) {}
    private final Map<String, Pending> pending = new ConcurrentHashMap<>();

    public synchronized CompletableFuture<String> register(String id, Map<String, Object> offer, BooleanSupplier owned) {
        if (pending.size() >= 256) throw new LiveFailure(EXCHANGE_BUSY);
        var answer = new CompletableFuture<String>();
        var exchange = new Pending(offer, owned, answer);
        if (pending.putIfAbsent(id, exchange) != null) throw new LiveFailure(EXCHANGE_CONFLICT);
        answer.whenComplete((ignored, failure) -> discard(id, exchange));
        return answer;
    }

    private void discard(String id, Pending registered) {
        // A late completion must not remove a replacement registered after a failed dispatch.
        pending.remove(id, registered);
    }

    Map<String, Object> fetch(String id) {
        return lookup(id).offer();
    }

    void answer(String id, String sdp) {
        var exchange = lookup(id);
        if (!sdp.startsWith("v=0") || sdp.length() > 32_768) throw new IllegalArgumentException("invalid SDP");
        if (!exchange.answer().complete(sdp)) throw new LiveFailure(EXCHANGE_CONFLICT);
    }

    private Pending lookup(String id) {
        var value = pending.get(id);
        if (value == null || value.answer().isDone()) throw new LiveFailure(NOT_FOUND);
        if (!value.owned().getAsBoolean()) {
            value.answer().completeExceptionally(new LiveFailure(EXCHANGE_CONFLICT));
            throw new LiveFailure(NOT_FOUND);
        }
        return value;
    }
}
