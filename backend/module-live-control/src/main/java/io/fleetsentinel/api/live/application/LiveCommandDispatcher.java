package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.messaging.producer.LiveCommandProducer;
import io.fleetsentinel.api.live.model.LiveSyncCommand;
import java.time.Clock;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;

/** Refresh active targets and drain the persistent outbox without blocking other callers on MQTT. */
@Slf4j
public final class LiveCommandDispatcher {
    private record Sync(String id, long time) {}
    private final Map<String, Sync> latest = new ConcurrentHashMap<>();
    private final Map<String, Map<?, ?>> reports = new ConcurrentHashMap<>();
    private final ReentrantLock publishing = new ReentrantLock();
    private long cursor;
    private final Clock clock;
    private final LiveSessions sessions;
    private final LiveCommands commands;
    private final LiveCommandProducer producer;

    public LiveCommandDispatcher(Clock clock, LiveSessions sessions, LiveCommands commands, LiveCommandProducer producer) {
        this.clock = clock;
        this.sessions = sessions;
        this.commands = commands;
        this.producer = producer;
        // On restart a vehicle with no remaining viewers still needs a stop command.
        commands.activeTargets().forEach(vehicle -> latest.put(vehicle, new Sync("", 0)));
    }

    @Scheduled(fixedDelay = 100, scheduler = "liveScheduler")
    public void dispatch() {
        if (!publishing.tryLock()) return;
        try {
            if (!producer.ready()) return;
            long now = clock.millis();
            var batch = commands.pending(now, cursor);
            if (batch.isEmpty() && cursor != 0) {
                cursor = 0;
                batch = commands.pending(now, cursor);
            }
            for (var command : batch) {
                // Resume at the first unsent row. Skip it for one round if it still fails at the front.
                if (!producer.publish(command)) {
                    if (command == batch.getFirst()) cursor = command.queued();
                    break;
                }
                cursor = command.queued();
            }
        } finally {
            publishing.unlock();
        }
    }

    @Scheduled(fixedDelay = 5000, scheduler = "liveScheduler")
    public void refresh() {
        var targets = new HashSet<>(sessions.activeVehicles());
        targets.addAll(latest.keySet());
        for (String vehicle : targets) {
            try {
                synchronized (sessions.vehicleLock(vehicle)) {
                    enqueue(vehicle);
                }
            } catch (RuntimeException failure) {
                log.warn("Cannot refresh live targets for {} ({})", vehicle, failure.getClass().getSimpleName());
            }
        }
        dispatch();
    }

    // The caller holds the vehicle lock through the change and the outbox write.
    void enqueue(String vehicle) {
        enqueue(sessions.command(vehicle));
    }

    void enqueue(LiveSyncCommand command) {
        String vehicle = command.vehicleId();
        long now = clock.millis();
        commands.submit(command, now);
        if (command.channels().isEmpty()) {
            latest.remove(vehicle);
            reports.remove(vehicle);
        } else {
            latest.put(vehicle, new Sync(command.commandId(), now));
        }
    }

    boolean accept(String vehicle, boolean congestion, Map<String, Object> result) {
        if (!congestion && !commands.report(vehicle, result)) return false;
        var sync = latest.get(vehicle);
        if (sync == null || !sync.id().equals(result.get("command_id"))) return false;
        long age = clock.millis() - sync.time();
        if (age < 0 || age > 5000) return false;
        if (congestion) {
            return result.get("stream") instanceof String stream
                    && sessions.relieveCongestion(vehicle, result.get("congested_peers"), stream);
        }
        if (!"applied".equals(result.get("status")) || !(result.get("live") instanceof Map<?, ?> live)) return false;
        reports.put(vehicle, live);
        return !Boolean.TRUE.equals(live.get("source_ended"))
                && sessions.relieveCongestion(vehicle, live.get("congested_peers"), null);
    }

    Map<?, ?> health(String vehicle) {
        return reports.get(vehicle);
    }
}
