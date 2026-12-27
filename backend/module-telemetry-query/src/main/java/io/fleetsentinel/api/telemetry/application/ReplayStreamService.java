package io.fleetsentinel.api.telemetry.application;

import io.fleetsentinel.api.telemetry.model.VehicleObservation;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/** 차량별로 재생 데이터를 걸러 구독자에게 전달한다. */
@Service
@RequiredArgsConstructor
@Slf4j
public class ReplayStreamService {

    @FunctionalInterface
    public interface Sink {
        boolean send(ReplayService.Frame frame);
    }

    private final ReplayService replay;

    /** 열려 있는 구독자. 푸시는 스케줄러 스레드 하나에서만 일어난다. */
    private final List<Subscriber> subscribers = new CopyOnWriteArrayList<>();

    public Runnable subscribe(String vehicle, Sink sink) {
        Subscriber sub = new Subscriber(sink, vehicle);
        subscribers.add(sub);
        log.info("재생 구독: vehicle={} (총 {}명)", vehicle, subscribers.size());
        return () -> subscribers.remove(sub);
    }

    /** 구독자가 있을 때만 다음 재생 창을 조회한다. */
    @Scheduled(fixedDelayString = "${fleetsentinel.api.push-interval-ms:250}")
    public void push() {
        if (subscribers.isEmpty()) {
            return;
        }
        ReplayService.Frame frame;
        try {
            frame = replay.poll();
        } catch (DataAccessException e) {
            log.warn("재생 조회 실패: 다음 주기에 같은 구간 재시도", e);
            return;
        }

        for (Subscriber sub : subscribers) {
            if (!sub.sink.send(sub.filter(frame))) subscribers.remove(sub);
        }
    }

    @RequiredArgsConstructor
    private static final class Subscriber {
        private final Sink sink;
        private final String vehicle;

        ReplayService.Frame filter(ReplayService.Frame frame) {
            if (vehicle == null || vehicle.isBlank()) return frame;
            return new ReplayService.Frame(filter(frame.signals()), filter(frame.perception()), frame.wrapped());
        }

        private <T extends VehicleObservation> List<T> filter(List<T> rows) {
            return rows.stream().filter(row -> vehicle.equals(row.vehicleId())).toList();
        }
    }
}
