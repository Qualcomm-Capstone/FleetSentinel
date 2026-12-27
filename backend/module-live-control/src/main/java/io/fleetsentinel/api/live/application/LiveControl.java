package io.fleetsentinel.api.live.application;

import io.fleetsentinel.api.live.dto.ExportResult;
import io.fleetsentinel.api.live.dto.FleetSnapshot;
import io.fleetsentinel.api.live.dto.LiveRequests.Change;
import io.fleetsentinel.api.live.dto.LiveRequests.Export;
import io.fleetsentinel.api.live.dto.LiveRequests.Retry;
import io.fleetsentinel.api.live.dto.ViewerSession;
import io.fleetsentinel.api.live.signaling.IceServers;
import io.fleetsentinel.mqtt.TelemetryEnvelope;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;

/** Serialize viewer changes and their snapshots only for the affected vehicle. */
@RequiredArgsConstructor
public final class LiveControl {
    private final LiveSessions sessions;
    private final LiveCommandDispatcher dispatcher;
    private final LiveStreams streams;
    private final LiveExports exports;
    private final @Nullable IceServers ice;

    public void observe(TelemetryEnvelope batch) {
        streams.observe(batch);
    }

    public void report(String vehicle, boolean congestion, Map<String, Object> result) {
        synchronized (sessions.vehicleLock(vehicle)) {
            if (dispatcher.accept(vehicle, congestion, result)) routeChanged(vehicle);
        }
    }

    private void routeChanged(String vehicle) {
        streams.routeChanged(vehicle);
        dispatcher.enqueue(vehicle);
    }

    public ViewerSession.Details open(String vehicle, String camera) {
        synchronized (sessions.vehicleLock(vehicle)) {
            var value = sessions.start(vehicle, camera == null ? "CAM_FRONT" : camera);
            if (ice != null && "mediamtx".equals(value.route())) streams.routeChanged(vehicle);
            dispatcher.enqueue(vehicle);
            return decorate(value);
        }
    }

    public FleetSnapshot fleet() {
        return streams.fleet();
    }

    public Map<String, Object> snapshot(String sid) {
        return streams.snapshot(sid);
    }

    public void listen(String sid, SignalSink sink) {
        streams.listen(sid, sink);
    }

    public ExportResult requestExport(String sid, Export request) {
        return exports.request(sessions.get(sid), request);
    }

    public ExportResult exportStatus(String sid, String requestId) {
        return exports.status(sessions.get(sid), requestId);
    }

    public ExportResult retryExport(String sid, String requestId, Retry request) {
        return exports.retry(sessions.get(sid), requestId, request);
    }

    public ViewerSession.Details view(String sid) {
        return decorate(sessions.get(sid));
    }

    private ViewerSession.Details decorate(ViewerSession view) {
        boolean peer = ice != null && "peer".equals(view.route());
        Boolean shared = peer ? sessions.shared(view.vehicle(), view.stream()) : null;
        String whep = !peer && view.stream() != null ? streams.whep(view.stream()) : null;
        return new ViewerSession.Details(view, sessions.cameras(), peer ? ice.issue() : null,
                shared, whep, dispatcher.health(view.vehicle()));
    }

    public ViewerSession.Details change(String sid, Change request) {
        String vehicle = sessions.get(sid).vehicle();
        synchronized (sessions.vehicleLock(vehicle)) {
            var before = sessions.get(sid);
            if (before.ended() != null) return decorate(before);
            boolean currentFrame = request.frameReceived() && before.stream().equals(request.frameStream());
            var view = sessions.change(sid, request.camera(), request.renew(), currentFrame, request.mutationVersion());
            boolean handover = currentFrame && "mediamtx".equals(request.frameRoute())
                    && sessions.switchedToRelay(sid, request.frameStream());
            if (!before.camera().equals(view.camera())) routeChanged(vehicle);
            else if (handover) dispatcher.enqueue(vehicle);
            return decorate(view);
        }
    }

    public ViewerSession stop(String sid) {
        String vehicle = sessions.get(sid).vehicle();
        synchronized (sessions.vehicleLock(vehicle)) {
            var view = sessions.stop(sid);
            routeChanged(vehicle);
            return view;
        }
    }
}
