package io.fleetsentinel.api.live.model;

/** Deadlines and first-frame receipt saved together when a viewer starts, renews or switches cameras. */
public record ViewerLease(long expiresMs, long presentUntilMs, long connectUntilMs, Long firstFrameMs) {}
