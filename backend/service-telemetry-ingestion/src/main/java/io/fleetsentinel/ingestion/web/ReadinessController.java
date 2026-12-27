package io.fleetsentinel.ingestion.web;

import io.fleetsentinel.ingestion.application.TelemetryIngestionService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
public class ReadinessController {
    private final TelemetryIngestionService ingestion;

    @GetMapping("/ready")
    public ResponseEntity<Void> ready() {
        return ResponseEntity.status(ingestion.isReady() ? 200 : 503).build();
    }
}
