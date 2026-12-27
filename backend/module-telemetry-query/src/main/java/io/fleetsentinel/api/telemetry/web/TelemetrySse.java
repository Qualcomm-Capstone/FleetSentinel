package io.fleetsentinel.api.telemetry.web;

import io.fleetsentinel.api.telemetry.application.AlertStreamService;
import io.fleetsentinel.api.telemetry.application.ReplayService;
import io.fleetsentinel.api.telemetry.application.ReplayStreamService;
import io.fleetsentinel.api.telemetry.model.AlertMessage;
import java.io.IOException;
import java.time.Duration;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** 요청마다 생성한다. 연결 종료와 이벤트 직렬화는 HTTP 경계에서 처리한다. */
final class TelemetrySse implements AlertStreamService.Sink, ReplayStreamService.Sink {
    private final SseEmitter emitter = new SseEmitter(Duration.ofHours(2).toMillis());

    SseEmitter bind(Runnable unsubscribe) {
        emitter.onCompletion(unsubscribe);
        emitter.onTimeout(unsubscribe);
        emitter.onError(error -> unsubscribe.run());
        return emitter;
    }

    @Override
    public boolean send(AlertMessage alert) {
        return emit(SseEmitter.event().id(alert.eventId()).name("alert").data(alert));
    }

    @Override
    public boolean heartbeat() {
        return emit(SseEmitter.event().comment("keepalive"));
    }

    @Override
    public void close() {
        emitter.complete();
    }

    @Override
    public boolean send(ReplayService.Frame frame) {
        for (var batch : frame.signalBatches()) {
            if (!emit(SseEmitter.event().name("signal").data(batch))) return false;
        }
        for (var observation : frame.perception()) {
            if (!emit(SseEmitter.event().name("perception").data(observation))) return false;
        }
        if (frame.wrapped()) {
            return emit(SseEmitter.event().name("epoch").data(new Epoch(System.currentTimeMillis())));
        }
        return true;
    }

    private boolean emit(SseEmitter.SseEventBuilder event) {
        try {
            emitter.send(event);
            return true;
        } catch (IOException | IllegalStateException error) {
            emitter.completeWithError(error);
            return false;
        }
    }

    private record Epoch(long at) {}
}
