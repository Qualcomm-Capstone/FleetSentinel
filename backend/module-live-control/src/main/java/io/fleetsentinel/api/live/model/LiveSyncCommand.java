package io.fleetsentinel.api.live.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Pattern;

/** One complete snapshot of the publishing targets for a vehicle. */
public record LiveSyncCommand(
        @JsonProperty("command_id") String commandId, @JsonProperty("vehicle_id") String vehicleId,
        long version, @JsonProperty("expires_at_ms") long expiresAtMs, List<Channel> channels,
        @JsonProperty("uplink_bps") int uplinkBps, @JsonProperty("stream_bps") int streamBps) implements LiveCommand {
    private static final Pattern TOKEN = Pattern.compile("[a-f0-9]{48}");
    private static final Pattern GENERATION = Pattern.compile("[a-f0-9]{32}");

    @Override @JsonProperty(value = "type", access = JsonProperty.Access.READ_ONLY)
    public String type() { return "live_sync"; }

    public LiveSyncCommand {
        if (version <= 0) throw new IllegalArgumentException("invalid live version");
        LivePolicy.checkBitrates(uplinkBps, streamBps);
        channels = List.copyOf(channels);
        var cameras = new HashSet<String>();
        var peers = new HashSet<String>();
        for (var channel : channels) {
            if (!cameras.add(channel.camera())) throw new IllegalArgumentException("duplicate live camera");
            String prefix = "live/" + vehicleId + "/" + channel.camera() + "/";
            if (channel.stream() == null || !channel.stream().startsWith(prefix)
                    || !GENERATION.matcher(channel.stream().substring(prefix.length())).matches())
                throw new IllegalArgumentException("invalid live stream identity");
            if (channel.peers() == null) continue;
            for (String peer : channel.peers()) {
                if (!TOKEN.matcher(peer).matches() || !peers.add(peer))
                    throw new IllegalArgumentException("invalid negotiation capability");
            }
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Channel(String camera, String stream, int viewers, @JsonProperty("publish_token") String publishToken,
                          Boolean media, List<String> peers) {
        public Channel {
            LivePolicy.checkCamera(camera);
            if (publishToken == null || !TOKEN.matcher(publishToken).matches())
                throw new IllegalArgumentException("invalid publish capability");
            if (peers != null) peers = List.copyOf(peers);
        }
    }
}
