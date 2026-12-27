package io.fleetsentinel.api.live.model;

/** The exact MQTT payload persisted for delivery and replay. */
public record PendingCommand(long queued, String vehicle, String payload) {}
