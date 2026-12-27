package io.fleetsentinel.api.live.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.api.live.model.LiveCommand.ExportAction;
import io.fleetsentinel.api.live.model.LiveCommand.ExportRequest;
import io.fleetsentinel.api.live.repository.LiveCommandRepository;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

class LiveCommandsIT extends LivePostgresFixture {
    private static final long NOW = 1_000_000;
    private static final String VEHICLE = "vehicle-1", OWNER = "viewer-1";
    private final LiveCommands commands = new LiveCommands(new LiveCommandRepository(db), tx, new ObjectMapper());

    @Test
    void pendingReplaysOnlyUnansweredCommandsInEnqueueOrderUntilTheirDeadline() {
        for (String id : List.of("save-z", "save-b", "save-a")) commands.submit(request(id), NOW, OWNER);
        assertThat(commands.report(VEHICLE, Map.of(
                "vehicle_id", VEHICLE, "command_id", "save-b", "status", "applied"))).isTrue();

        assertThat(commands.pending(NOW)).extracting(command -> message(command).get("command_id"))
                .containsExactly("save-z", "save-a");
        long cursor = commands.pending(NOW).getFirst().queued();
        assertThat(commands.pending(NOW, cursor)).extracting(command -> message(command).get("command_id"))
                .containsExactly("save-a");
        assertThat(commands.pending(NOW + 300_000)).isEmpty();
    }

    @Test
    void failedStatusReservationRollsBackCleanupOfThePreviousPoll() {
        commands.submit(request("save"), NOW, OWNER);
        commands.submit(poll("old", NOW + 10_000), NOW, OWNER);
        var previous = commands.find("old");

        // The new poll collides with the original export after its expired predecessor has been deleted.
        assertThatThrownBy(() -> commands.queryStatus(poll("save", NOW + 20_000), NOW + 10_000, OWNER,
                () -> { throw new AssertionError("failed polls cannot be dispatched"); }))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("already used");
        assertThat(commands.find("old")).isEqualTo(previous);
    }

    @Test
    void pendingSkipsEarlierPagesWithoutRepeatingOrDroppingCommands() {
        for (int i = 0; i < 65; i++) commands.submit(request("save-" + i), NOW, OWNER);
        var first = commands.pending(NOW, 0);
        assertThat(first).hasSize(64);
        assertThat(commands.pending(NOW, first.getLast().queued())).extracting(row -> message(row).get("command_id"))
                .containsExactly("save-64");
    }

    private static ExportRequest request(String id) {
        return new ExportRequest(id, VEHICLE, NOW + 300_000, 100L, 200L, "video", "CAM_FRONT", null);
    }

    private static ExportAction poll(String id, long expiresMs) {
        return new ExportAction("raw_export_status", id, VEHICLE, "save", expiresMs);
    }
}
