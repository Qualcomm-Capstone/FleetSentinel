package io.fleetsentinel.api.telemetry.model;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum OperationsPeriod {
    HOURS_1(ChronoUnit.MINUTES, "minute", Duration.ofHours(1)),
    HOURS_24(ChronoUnit.HOURS, "hour", Duration.ofHours(24)),
    DAYS_7(ChronoUnit.HOURS, "hour", Duration.ofDays(7)),
    DAYS_30(ChronoUnit.DAYS, "day", Duration.ofDays(30)),
    DAYS_365(ChronoUnit.DAYS, "day", Duration.ofDays(365));

    private final ChronoUnit resolution;
    private final String resolutionName;
    private final Duration window;

    public Instant windowEnd(Instant start) {
        requireAligned(start);
        return start.plus(window);
    }

    public Instant bucketEnd(Instant start) {
        requireAligned(start);
        return start.plus(1, resolution);
    }

    private void requireAligned(Instant start) {
        if (!start.equals(start.truncatedTo(resolution))) {
            throw new IllegalArgumentException("Start must be aligned to the selected resolution");
        }
    }
}
