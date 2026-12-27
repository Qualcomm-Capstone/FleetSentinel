package io.fleetsentinel.api.live.messaging.producer;

import io.fleetsentinel.api.live.messaging.LiveMqttConnection;
import io.fleetsentinel.api.live.model.PendingCommand;
import java.nio.charset.StandardCharsets;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public final class LiveCommandProducer {
    private final LiveMqttConnection connection;

    public boolean ready() {
        return connection.ready();
    }

    /** Broker acceptance is provisional until the vehicle reports the command. */
    public boolean publish(PendingCommand command) {
        return connection.publish("fleet/v1/" + command.vehicle() + "/command",
                command.payload().getBytes(StandardCharsets.UTF_8));
    }
}
