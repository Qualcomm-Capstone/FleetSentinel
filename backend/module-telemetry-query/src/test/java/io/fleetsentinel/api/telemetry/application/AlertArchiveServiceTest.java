package io.fleetsentinel.api.telemetry.application;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import io.fleetsentinel.api.telemetry.model.AlertMessage.Severity;
import io.fleetsentinel.api.telemetry.model.AlertMessage.Type;
import io.fleetsentinel.api.telemetry.model.AlertMessage;
import io.fleetsentinel.api.telemetry.repository.IncidentRepository;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class AlertArchiveServiceTest {
    private final IncidentRepository incidents = mock(IncidentRepository.class);
    private final AlertArchiveService archive = new AlertArchiveService(incidents);

    @ParameterizedTest
    @EnumSource(value = Type.class, names = {"ODD_EXITED", "UNPLANNED_STOP", "SENSOR_FAULT", "TELEMETRY_STALE"})
    void persistsIncidentStarts(Type type) {
        var alert = alert(type);
        archive.archive(alert);
        verify(incidents).insert(alert);
    }

    @ParameterizedTest
    @EnumSource(value = Type.class, names = {"ODD_SUSTAINED", "ODD_RETURNED", "STOP_CLEARED",
            "SENSOR_RECOVERED", "TELEMETRY_RECOVERED"})
    void ignoresEscalationsAndRecoveries(Type type) {
        archive.archive(alert(type));
        verifyNoInteractions(incidents);
    }

    private static AlertMessage alert(Type type) {
        return new AlertMessage("e", type, Severity.WARNING, "v", "b", 1, 1000, 1100, "map", 1.0, 2.0, "alert");
    }
}
