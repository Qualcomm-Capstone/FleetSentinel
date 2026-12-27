package io.fleetsentinel.api.telemetry.application;

import io.fleetsentinel.api.telemetry.model.ClipSummary;
import io.fleetsentinel.api.telemetry.model.PipelineHealth;
import io.fleetsentinel.api.telemetry.model.VehicleSummary;
import io.fleetsentinel.api.telemetry.repository.TelemetryRepository;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class TelemetryQueryService {

    private static final int MAX_CLIPS = 1_000;
    private final TelemetryRepository telemetry;

    public VehicleSummary.Roster vehicles() {
        return new VehicleSummary.Roster(telemetry.vehicles());
    }

    public List<ClipSummary> clips(int limit) {
        return telemetry.clips(Math.min(limit, MAX_CLIPS));
    }

    public PipelineHealth health() {
        var counts = telemetry.counts();
        var progress = telemetry.progress();
        long missing = progress.stream().mapToLong(PipelineHealth.Progress::missing).sum();
        return new PipelineHealth(counts, progress, missing, telemetry.duplicatePressure());
    }
}
