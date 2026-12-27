package io.fleetsentinel.api.telemetry.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleetsentinel.api.telemetry.model.PipelineHealth;
import io.fleetsentinel.api.telemetry.repository.TelemetryRepository;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TelemetryQueryServiceTest {
    private final TelemetryRepository telemetry = mock(TelemetryRepository.class);
    private final TelemetryQueryService service = new TelemetryQueryService(telemetry);

    @ParameterizedTest
    @CsvSource({"1,1", "1000,1000", "1001,1000", "999999,1000", "2147483647,1000"})
    void capsResultLimitBeforeQuerying(int requested, int expected) {
        service.clips(requested);
        verify(telemetry).clips(expected);
    }

    @Test
    void sumsSequenceGapsAcrossVehiclesAndBoots() {
        var counts = new PipelineHealth.Counts(30, 2, 1);
        var progress = List.of(new PipelineHealth.Progress("v1", "a", 10, 11, 1),
                new PipelineHealth.Progress("v1", "b", 10, 12, 2),
                new PipelineHealth.Progress("v2", "c", 10, 15, 5));
        var duplicates = List.of(new PipelineHealth.DuplicatePressure("signals", 31, 1));
        when(telemetry.counts()).thenReturn(counts);
        when(telemetry.progress()).thenReturn(progress);
        when(telemetry.duplicatePressure()).thenReturn(duplicates);

        assertThat(service.health()).isEqualTo(new PipelineHealth(counts, progress, 8, duplicates));
    }
}
