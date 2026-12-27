package io.fleetsentinel.api.live.web;

import io.fleetsentinel.api.live.application.LiveControl;
import io.fleetsentinel.api.live.application.LiveSignalingService;
import io.fleetsentinel.api.live.application.MediaSessions;
import io.fleetsentinel.api.live.dto.ExportResult;
import io.fleetsentinel.api.live.dto.FleetSnapshot;
import io.fleetsentinel.api.live.dto.LiveRequests.Change;
import io.fleetsentinel.api.live.dto.LiveRequests.Export;
import io.fleetsentinel.api.live.dto.LiveRequests.MediaAccess;
import io.fleetsentinel.api.live.dto.LiveRequests.Offer;
import io.fleetsentinel.api.live.dto.LiveRequests.Open;
import io.fleetsentinel.api.live.dto.LiveRequests.Retry;
import io.fleetsentinel.api.live.dto.ViewerSession;
import jakarta.servlet.http.HttpServletResponse;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequiredArgsConstructor
@ConditionalOnProperty(name = "fleetsentinel.live.enabled", havingValue = "true")
public final class LiveController {
    private static final String VIEWS = "/api/live/views";
    private final LiveControl control;
    private final LiveSignalingService signaling;
    private final MediaSessions media;

    @GetMapping("/api/fleet")
    FleetSnapshot fleet() {
        return control.fleet();
    }

    @PostMapping(VIEWS)
    @ResponseStatus(HttpStatus.CREATED)
    ViewerSession.Details open(@RequestBody Open request) {
        return control.open(request.vehicle(), request.camera());
    }

    @GetMapping(VIEWS + "/{sid}")
    ViewerSession.Details get(@PathVariable String sid) {
        return control.view(sid);
    }

    @PatchMapping(VIEWS + "/{sid}")
    ViewerSession.Details change(@PathVariable String sid, @RequestBody Change request) {
        return control.change(sid, request);
    }

    @DeleteMapping(VIEWS + "/{sid}")
    ViewerSession stop(@PathVariable String sid) {
        return control.stop(sid);
    }

    @PostMapping(path = VIEWS + "/{sid}/offer", produces = "application/sdp")
    DeferredResult<String> offer(@PathVariable String sid, @RequestBody Offer request) {
        var answer = signaling.offer(sid, request.stream(), request.sdp());
        var response = new DeferredResult<String>(15_000L);
        response.onTimeout(() -> response.setErrorResult(new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT)));
        response.onCompletion(() -> answer.cancel(false));
        answer.whenComplete((sdp, error) -> {
            if (error == null) response.setResult(sdp);
            else response.setErrorResult(error);
        });
        return response;
    }

    @GetMapping(VIEWS + "/{sid}/signals")
    Map<String, Object> snapshot(@PathVariable String sid) {
        return control.snapshot(sid);
    }

    @GetMapping(value = VIEWS + "/{sid}/signals/stream", produces = "text/event-stream")
    SseEmitter stream(@PathVariable String sid, HttpServletResponse response) {
        response.setHeader("X-Accel-Buffering", "no");
        var emitter = new SignalEmitter();
        control.listen(sid, emitter);
        return emitter;
    }

    @PostMapping("/internal/live/media-auth")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void authorize(@RequestBody MediaAccess request) {
        if (!media.authorize(request)) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
    }

    @PostMapping(VIEWS + "/{sid}/exports")
    ResponseEntity<?> request(@PathVariable String sid, @RequestBody Export request) {
        return response(control.requestExport(sid, request));
    }

    @GetMapping(VIEWS + "/{sid}/exports/{id}")
    ResponseEntity<?> status(@PathVariable String sid, @PathVariable String id) {
        return response(control.exportStatus(sid, id));
    }

    @PostMapping(VIEWS + "/{sid}/exports/{id}/retry")
    ResponseEntity<?> retry(@PathVariable String sid, @PathVariable String id, @RequestBody Retry request) {
        return response(control.retryExport(sid, id, request));
    }

    private static ResponseEntity<?> response(ExportResult result) {
        return ResponseEntity.status(result.pending() ? HttpStatus.ACCEPTED : HttpStatus.OK).body(result.body());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<?> invalid(IllegalArgumentException error) {
        return ResponseEntity.badRequest().body(Map.of("error", error.getMessage()));
    }
}
