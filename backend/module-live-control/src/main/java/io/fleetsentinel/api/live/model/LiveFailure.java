package io.fleetsentinel.api.live.model;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

/** Failures that require distinct handling by the caller. */
@Getter
@RequiredArgsConstructor
public final class LiveFailure extends RuntimeException {
    public enum Reason { NOT_FOUND, VIEW_ENDED, EXCHANGE_BUSY, EXCHANGE_CONFLICT }
    private final Reason reason;
}
