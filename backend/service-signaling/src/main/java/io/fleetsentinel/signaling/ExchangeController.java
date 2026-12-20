package io.fleetsentinel.signaling;

import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;
import org.springframework.web.server.ResponseStatusException;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Single-instance, bounded SDP exchange. ICE candidates travel in the completed
 * descriptions. The edge receives a fresh one-use capability over authenticated MQTT.
 */
@RestController
final class ExchangeController {
    record Pending(String offer, DeferredResult<String> answer) {}
    private final Map<String, Pending> pending = new HashMap<>();
    private final byte[] authorization;

    ExchangeController(@Value("${SIGNALING_SECRET}") String secret) {
        if (secret.isBlank() || secret.length() < 32) throw new IllegalArgumentException("Missing signaling secret");
        authorization = ("Bearer " + secret).getBytes(UTF_8);
    }

    @GetMapping("/ready")
    void ready() {}

    @PostMapping(path = "/offers", consumes = "application/json", produces = "application/sdp")
    synchronized DeferredResult<String> offer(@RequestHeader("Authorization") String auth,
            @RequestHeader("X-Exchange") String id, @RequestBody String offer) {
        if (!MessageDigest.isEqual(authorization, auth.getBytes(UTF_8)))
            throw new ResponseStatusException(HttpStatus.FORBIDDEN);
        if (!id.matches("[a-f0-9]{48}") || offer.length() > 49152)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        if (pending.size() >= 256) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
        var result = new DeferredResult<String>(15000L);
        var exchange = new Pending(offer, result);
        if (pending.putIfAbsent(id, exchange) != null) throw new ResponseStatusException(HttpStatus.CONFLICT);
        result.onTimeout(() -> result.setErrorResult(new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT)));
        result.onCompletion(() -> remove(id, exchange));
        return result;
    }

    private synchronized void remove(String id, Pending exchange) {
        pending.remove(id, exchange);
    }

    private Pending lookup(String auth) {
        if (!auth.startsWith("Bearer ")) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
        Pending value = pending.get(auth.substring(7));
        if (value == null || value.answer().isSetOrExpired()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return value;
    }

    @GetMapping(value = "/offers", produces = "application/json")
    synchronized ResponseEntity<String> fetch(@RequestHeader("Authorization") String auth) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(lookup(auth).offer());
    }

    @PostMapping(value = "/answers", consumes = "application/sdp")
    synchronized void answer(@RequestHeader("Authorization") String auth, @RequestBody String sdp) {
        var exchange = lookup(auth);
        if (sdp.length() > 32768 || !sdp.startsWith("v=0"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        if (!exchange.answer().setResult(sdp)) throw new ResponseStatusException(HttpStatus.CONFLICT);
        pending.remove(auth.substring(7));
    }
}
