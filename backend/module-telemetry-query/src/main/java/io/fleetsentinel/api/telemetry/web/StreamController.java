package io.fleetsentinel.api.telemetry.web;

import io.fleetsentinel.api.telemetry.application.ReplayStreamService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class StreamController {

    private final ReplayStreamService streams;

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(@RequestParam(required = false) String vehicle) {
        var stream = new TelemetrySse();
        return stream.bind(streams.subscribe(vehicle, stream));
    }
}
