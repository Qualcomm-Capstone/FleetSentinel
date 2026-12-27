package io.fleetsentinel.api.clip.model;

/** The request conflicts with an already accepted manifest or upload generation. */
public final class ClipConflict extends RuntimeException {
    public ClipConflict(String message) { super(message); }
}
