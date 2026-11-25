package io.fleetsentinel.api.analytics;

import io.fleetsentinel.api.alert.AlertMessage.Type;
import io.fleetsentinel.api.analytics.OperationsQueries.Period;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequiredArgsConstructor
public class OperationsController {
    private final OperationsQueries queries;
    private final OperationsIncidents incidents;

    @GetMapping("/api/operations")
    public OperationsReport operations(@RequestParam(defaultValue = "DAYS_7") Period period) {
        return queries.report(period, Instant.now());
    }

    @GetMapping("/api/operations/incidents")
    public OperationsIncidents.IncidentPage incidents(@RequestParam Period period, @RequestParam Instant start,
            @RequestParam(required = false) String vehicleId, @RequestParam(required = false) Type type, @RequestParam(defaultValue = "0") int page) {
        if (page < 0 || page > 10_000 || start.isBefore(Instant.EPOCH)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid incident bucket or page");
        }
        Instant until;
        try {
            if (vehicleId != null && vehicleId.isBlank()) throw new IllegalArgumentException("Empty vehicle ID");
            until = vehicleId == null ? period.bucketEnd(start) : period.windowEnd(start);
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }
        return incidents.page(start, until, type, vehicleId, page);
    }

    @GetMapping("/api/operations/incidents/detail")
    public OperationsIncidents.IncidentDetail incident(@RequestParam String eventId) {
        return incidents.detail(eventId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Incident not found"));
    }
}
