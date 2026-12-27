package io.fleetsentinel.api.live.application;

import java.io.IOException;
import java.util.Map;

public interface SignalSink {
    void update(String event, Map<String, Object> data) throws IOException;
    void heartbeat() throws IOException;
    void complete();
    void completeWithError(Throwable error);
    void onCompletion(Runnable callback);
}
