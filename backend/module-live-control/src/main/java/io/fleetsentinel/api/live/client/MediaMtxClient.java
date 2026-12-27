package io.fleetsentinel.api.live.client;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

public final class MediaMtxClient implements AutoCloseable {
    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
    private final String api;

    public MediaMtxClient(String api) {
        this.api = api.replaceFirst("/+$", "");
    }

    public boolean enabled() {
        return !api.isBlank();
    }

    public boolean kick(String id) throws IOException, InterruptedException {
        var uri = URI.create(api + "/v3/webrtcsessions/kick/" + id);
        var request = HttpRequest.newBuilder(uri).timeout(TIMEOUT)
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        int code = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        return code == 200 || code == 404;
    }

    @Override public void close() {
        http.close();
    }
}
