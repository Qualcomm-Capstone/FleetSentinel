package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.dto.FleetSnapshot;
import io.fleetsentinel.api.live.dto.ViewerSession;
import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;

/** Each viewer drains a bounded mailbox off the MQTT thread. Overflow requests a fresh snapshot. */
@RequiredArgsConstructor
public final class LiveStreams implements AutoCloseable {
    private record Update(String event, Map<String, Object> data) {}
    private static final Update SNAPSHOT = new Update("snapshot", Map.of());
    private static final Update ROUTE = new Update("route_changed", Map.of());
    private static final class Listener {
        final ArrayBlockingQueue<Update> queue = new ArrayBlockingQueue<>(16);
        volatile boolean recheck;
    }
    private final Map<String, Set<Listener>> listeners = new ConcurrentHashMap<>();
    private final ExecutorService readers = Executors.newVirtualThreadPerTaskExecutor();
    private final LiveSessions sessions;
    private final LiveSignals signals;
    private final String mediaUrl;

    void observe(TelemetryEnvelope batch) {
        samples(batch.data().getVehicleId(), signals.observe(batch));
    }

    FleetSnapshot fleet() {
        return new FleetSnapshot(signals.fleet());
    }

    String whep(String stream) {
        return mediaUrl + "/" + stream + "/whep";
    }

    synchronized void routeChanged(String vehicle) {
        for (var listener : listeners.getOrDefault(vehicle, Set.of())) {
            // Invalidate even if the mailbox is full or a snapshot replaces the wakeup.
            listener.recheck = true;
            listener.queue.offer(ROUTE);
        }
    }

    void samples(String vehicle, Map<String, Object> changes) {
        if (changes.isEmpty()) return;
        var update = new Update("samples", changes);
        for (var listener : listeners.getOrDefault(vehicle, Set.of())) {
            if (!listener.queue.offer(update)) {
                listener.queue.clear();
                listener.queue.offer(SNAPSHOT);
            }
        }
    }

    private ViewerSession activeViewer(String sid) {
        var view = sessions.get(sid);
        if (view.ended() != null) throw new LiveFailure(LiveFailure.Reason.VIEW_ENDED);
        return view;
    }

    Map<String, Object> snapshot(String sid) {
        return signals.snapshot(activeViewer(sid).vehicle());
    }

    synchronized void listen(String sid, SignalSink sink) {
        var initial = activeViewer(sid);
        String vehicle = initial.vehicle();
        var listener = new Listener();
        listeners.compute(vehicle, (key, current) -> {
            if (current == null) current = ConcurrentHashMap.newKeySet();
            current.add(listener);
            return current;
        });
        var task = readers.submit(() -> {
            try {
                String notified = null;
                Update update = SNAPSHOT;
                var view = initial;
                while (!Thread.currentThread().isInterrupted()) {
                    // Samples share the validated lease until its deadline or an explicit
                    // camera/route/stop event. A heartbeat may have renewed it in the DB.
                    if (listener.recheck || sessions.remainingMs(view) <= 0) {
                        listener.recheck = false;
                        view = sessions.get(sid);
                        if (view.ended() != null) break;
                    }
                    String stream = view.stream();
                    if ("mediamtx".equals(view.route()) && !stream.equals(notified)) {
                        notified = stream;
                        sink.update("route_changed", Map.of("stream", stream, "whep_url", whep(stream)));
                    }
                    if (update == null) sink.heartbeat();
                    else if (update != ROUTE) sink.update(update.event(),
                            update == SNAPSHOT ? signals.snapshot(vehicle) : update.data());
                    update = listener.queue.poll(Math.min(5000, sessions.remainingMs(view)), TimeUnit.MILLISECONDS);
                }
                sink.complete();
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            } catch (IOException | RuntimeException disconnected) {
                sink.completeWithError(disconnected);
            } finally {
                listeners.computeIfPresent(vehicle, (key, current) -> {
                    current.remove(listener);
                    return current.isEmpty() ? null : current;
                });
            }
        });
        sink.onCompletion(() -> task.cancel(true));
    }

    @Override public void close() {
        readers.shutdownNow();
    }
}
