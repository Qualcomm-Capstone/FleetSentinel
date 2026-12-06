package io.fleetsentinel.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

class SqlPipelineEnvironmentTest {
    @Test
    void explicitArgumentsOverrideEnvironmentAndBlankSettingsKeepDefaults() {
        var parameters = SqlPipeline.parameters(
                new String[]{"--bootstrap", "explicit:9092"},
                Map.of("KAFKA_BOOTSTRAP", "cloud:9092",
                        "CLICKHOUSE_URL", "jdbc:ch://db:8123/fleet",
                        "STORAGE_GROUP", "cloud-storage",
                        "BATCH_SIZE", " ",
                        "UNRELATED_SECRET", "unused"),
                "STORAGE_GROUP");

        assertThat(parameters.toMap()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "bootstrap", "explicit:9092",
                "clickhouse", "jdbc:ch://db:8123/fleet",
                "group", "cloud-storage"));
    }
}
