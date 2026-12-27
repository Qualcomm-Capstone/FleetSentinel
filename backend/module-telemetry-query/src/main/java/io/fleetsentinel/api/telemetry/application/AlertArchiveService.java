package io.fleetsentinel.api.telemetry.application;

import io.fleetsentinel.api.telemetry.model.AlertMessage;
import io.fleetsentinel.api.telemetry.repository.IncidentRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class AlertArchiveService {
    private final IncidentRepository incidents;

    public void archive(AlertMessage alert) {
        // 최초 발생만 사건으로 저장한다. 심화·복구 알림은 실시간 스트림으로만 전달한다.
        if (alert.type().isIncident()) incidents.insert(alert);
    }
}
