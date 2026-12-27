package io.fleetsentinel.api.telemetry.web;

import io.fleetsentinel.api.telemetry.application.OperationsService;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import io.fleetsentinel.api.telemetry.model.Incident;
import io.fleetsentinel.api.telemetry.model.OperationsPeriod;
import io.fleetsentinel.api.telemetry.model.OperationsReport;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
public class OperationsController {
    private final OperationsService operations;

    @GetMapping("/api/operations")
    public OperationsReport operations(@RequestParam(defaultValue = "DAYS_7") OperationsPeriod period) {
        return operations.report(period);
    }

    @GetMapping("/api/operations/incidents")
    public Incident.Page incidents(@RequestParam OperationsPeriod period, @RequestParam Instant start,
            @RequestParam(required = false) String vehicleId, @RequestParam(required = false) Type type,
            @RequestParam(defaultValue = "0") int page) {
        return operations.incidents(period, start, vehicleId, type, page);
    }

    @GetMapping("/api/operations/incidents/detail")
    public Incident.Detail incident(@RequestParam String eventId) {
        return operations.incident(eventId);
    }
}
