package io.fleetsentinel.api.telemetry.application;

import static io.fleetsentinel.api.telemetry.model.OperationsPeriod.DAYS_7;
import static io.fleetsentinel.api.telemetry.model.OperationsPeriod.HOURS_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import io.fleetsentinel.api.telemetry.model.Incident.Position;
import io.fleetsentinel.api.telemetry.model.Incident;
import io.fleetsentinel.api.telemetry.model.OperationsMetrics;
import io.fleetsentinel.api.telemetry.model.OperationsReport.Vehicle;
import io.fleetsentinel.api.telemetry.repository.IncidentRepository;
import io.fleetsentinel.api.telemetry.repository.OperationsRepository;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class OperationsServiceTest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private final OperationsRepository operations = mock(OperationsRepository.class);
    private final IncidentRepository incidents = mock(IncidentRepository.class);
    private final OperationsService service = new OperationsService(operations, incidents);

    @Test
    void alignsWindowFillsEmptyMinutesAndSortsVehicles() {
        Instant until = START.plusSeconds(3600);
        var totals = Map.of("SENSOR_FAULT", 2L);
        var counts = Map.of("SENSOR_FAULT", 1L);
        var metrics = new OperationsMetrics(totals, Map.of(START, totals), Map.of("v2", counts, "v1", counts));
        when(operations.metrics(START, until, ChronoUnit.MINUTES)).thenReturn(metrics);

        var report = service.report(HOURS_1, until.minusMillis(1));

        assertThat(report.from()).isEqualTo(START);
        assertThat(report.until()).isEqualTo(until);
        assertThat(report.resolution()).isEqualTo("minute");
        assertThat(report.totals()).isEqualTo(totals);
        assertThat(report.trend()).hasSize(60);
        assertThat(report.trend().getFirst().metrics()).isEqualTo(totals);
        assertThat(report.trend().getLast().metrics()).isEmpty();
        assertThat(report.vehicles()).extracting(Vehicle::vehicleId).containsExactly("v1", "v2");
    }

    @Test
    void paginatesSingleBucketAndUsesWholeWindowForVehicle() {
        var incident = new Incident("event", "v1", Type.SENSOR_FAULT, 1, null, "fault", "", "", null, null);
        when(incidents.find(START, START.plusSeconds(3600), Type.SENSOR_FAULT, null, 26, 50))
                .thenReturn(Collections.nCopies(26, incident));
        var page = service.incidents(DAYS_7, START, null, Type.SENSOR_FAULT, 2);
        assertThat(page.items()).hasSize(25);
        assertThat(page.hasMore()).isTrue();

        var vehiclePage = service.incidents(DAYS_7, START, "v1", null, 0);
        verify(incidents).find(START, START.plus(7, ChronoUnit.DAYS), null, "v1", 26, 0);
        assertThat(vehiclePage.hasMore()).isFalse();
    }

    @ParameterizedTest
    @CsvSource({"-1,0,v1", "10001,0,v1", "1,-3600,v1", "1,1,v1", "1,0,' '"})
    void rejectsInvalidPageTimeAndVehicleBeforeQuerying(int page, long start, String vehicle) {
        assertThatThrownBy(() -> service.incidents(DAYS_7, Instant.ofEpochSecond(start), vehicle, null, page))
                .isInstanceOf(OperationsService.InvalidIncidentQuery.class);
        verifyNoInteractions(incidents);
    }

    @Test
    void boundsSignalWindowAndPrefersPositionRecordedWithAlert() {
        var event = new Incident("exit", "v1", Type.ODD_EXITED, 50_000, 600_000L, "exit",
                "boot", "map", 1.0, 2.0);
        var trail = List.of(new Position(45_000, 0, 1, "map"));
        when(incidents.findById("exit")).thenReturn(Optional.of(event));
        when(incidents.positions(event, "boot", 30_000)).thenReturn(trail);

        var detail = service.incident("exit");
        verify(incidents).samples(event, "ego_pose", "lon", 30_000, 250_000);
        assertThat(detail.location()).isEqualTo(new Position(50_000, 1, 2, "map"));
        assertThat(detail.trail()).isEqualTo(trail);
    }

    @Test
    void onlyResolvesLegacyTrailWhenSourceIdentifiesOneTrip() {
        var event = new Incident("fault", "v1", Type.SENSOR_FAULT, 50_000, null, "fault", "", "", null, null);
        when(incidents.findById("fault")).thenReturn(Optional.of(event));
        var ambiguous = service.incident("fault");
        verify(incidents).samples(event, "fleet_status", "sensor_healthy", 30_000, 70_000);
        verify(incidents, never()).positions(any(), any(), anyLong());
        assertThat(ambiguous.location()).isNull();

        var fix = new Position(45_000, 0, 1, "map");
        when(incidents.uniqueBootId(event, "fleet_status")).thenReturn(Optional.of("boot"));
        when(incidents.positions(event, "boot", 30_000)).thenReturn(List.of(fix));
        assertThat(service.incident("fault").location()).isEqualTo(fix);
    }

    @Test
    void missingIncidentReturnsNotFound() {
        assertThatThrownBy(() -> service.incident("missing"))
                .isInstanceOf(OperationsService.IncidentNotFound.class);
    }
}
