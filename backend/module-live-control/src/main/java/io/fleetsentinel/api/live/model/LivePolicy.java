package io.fleetsentinel.api.live.model;

import java.util.List;
import java.util.regex.Pattern;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/** Shared limits for admission and the desired state sent to the vehicle. */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class LivePolicy {
    public static final List<String> CAMERAS = List.of(
            "CAM_FRONT", "CAM_FRONT_LEFT", "CAM_FRONT_RIGHT", "CAM_BACK", "CAM_BACK_LEFT", "CAM_BACK_RIGHT");
    public static final int MIN_BPS = 100_000;
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,80}");

    public static String identity(String id) {
        if (id == null || !ID.matcher(id).matches()) throw new IllegalArgumentException("invalid identity");
        return id;
    }

    public static void checkCamera(String camera) {
        if (camera == null || !CAMERAS.contains(camera)) throw new IllegalArgumentException("unknown camera");
    }

    public static void checkBitrates(int uplinkBps, int streamBps) {
        if (streamBps < MIN_BPS || streamBps > 2_000_000 || uplinkBps < MIN_BPS || uplinkBps > 6_000_000)
            throw new IllegalArgumentException("unsupported live bitrate budget");
    }
}
