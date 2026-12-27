package io.fleetsentinel.api.live.web;

import io.fleetsentinel.api.live.application.SignalSink;
import java.io.IOException;
import java.util.Map;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

final class SignalEmitter extends SseEmitter implements SignalSink {
    SignalEmitter() {
        super(0L);
    }

    @Override public void update(String name, Map<String, Object> data) throws IOException {
        send(event().name(name).data(data));
    }

    @Override public void heartbeat() throws IOException {
        send(event().comment("heartbeat"));
    }
}
