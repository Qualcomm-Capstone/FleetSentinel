package io.fleetsentinel.api.live.signaling;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Issue separate short-lived TURN credentials to the browser and the edge. */
public final class IceServers {
    private final Clock clock;
    private final String stun;
    private final String turn;
    private final String secret;
    private final SecureRandom random = new SecureRandom();

    public IceServers(Clock clock, String stun, String turn, String secret) {
        this.clock = clock;
        this.stun = stun;
        this.turn = turn;
        this.secret = secret;
        if (!turn.isBlank() && (secret.isBlank() || !turn.matches("turns?:.+")))
            throw new IllegalArgumentException("A TURN URL requires a valid scheme and TURN_SHARED_SECRET");
    }

    public List<Map<String, String>> issue() {
        var servers = new ArrayList<Map<String, String>>();
        if (!stun.isBlank()) servers.add(Map.of("urls", stun));
        if (!turn.isBlank()) {
            byte[] nonce = new byte[8];
            random.nextBytes(nonce);
            String user = (clock.instant().getEpochSecond() + 900) + ":" + HexFormat.of().formatHex(nonce);
            try {
                Mac mac = Mac.getInstance("HmacSHA1");
                mac.init(new SecretKeySpec(secret.getBytes(UTF_8), mac.getAlgorithm()));
                String password = Base64.getEncoder().encodeToString(mac.doFinal(user.getBytes(UTF_8)));
                servers.add(Map.of("urls", turn, "username", user, "credential", password));
            } catch (GeneralSecurityException unavailable) {
                throw new IllegalStateException("Cannot issue TURN credentials", unavailable);
            }
        }
        return servers;
    }
}
