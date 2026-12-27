package io.fleetsentinel.api.live.signaling;

import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "fleetsentinel.live", name = {"enabled", "direct"}, havingValue = "true")
public final class ExchangeController {
    private final OfferExchange exchange;

    @GetMapping(value = "/offers", produces = "application/json")
    ResponseEntity<Map<String, Object>> fetch(@RequestHeader("Authorization") String auth) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(exchange.fetch(peerId(auth)));
    }

    @PostMapping(value = "/answers", consumes = "application/sdp")
    void answer(@RequestHeader("Authorization") String auth, @RequestBody String sdp) {
        exchange.answer(peerId(auth), sdp);
    }

    private static String peerId(String auth) {
        if (!auth.startsWith("Bearer ")) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
        return auth.substring(7);
    }
}
