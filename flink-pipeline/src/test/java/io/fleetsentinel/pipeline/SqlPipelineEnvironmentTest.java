package io.fleetsentinel.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.fleetsentinel.pipeline.SqlPipeline.Job;
import java.util.Map;
import org.apache.flink.configuration.ConfigOption;
import org.junit.jupiter.api.Test;

class SqlPipelineEnvironmentTest {
    @Test
    void explicitArgumentsOverrideEnvironmentAndBlankSettingsKeepDefaults() {
        var parameters = PipelineOptions.parameters(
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

    @Test
    void checkpointIntervalAppliesOnlyToTheJob() {
        var parameters = PipelineOptions.parameters(new String[0], Map.of("CHECKPOINT_MS", "6500"), null);
        assertThat(parameters.getLong("checkpoint-ms")).isEqualTo(6500);
        var connector = new FleetTableFactory();
        assertThat(connector.optionalOptions()).extracting(ConfigOption::key)
                .contains("job", "group", "dedup-window", "alert-topic", "batch-size")
                .doesNotContain("checkpoint-ms", "role");
    }

    @Test
    void storageDdlEscapesCredentialsAndUsesTheSelectedGroup() {
        var parameters = PipelineOptions.parameters(new String[]{"--group", "chosen"},
                Map.of("STORAGE_GROUP", "unused", "CLICKHOUSE_PASSWORD", "a'$1\\b", "BATCH_SIZE", " "),
                "STORAGE_GROUP");
        var tables = new SqlPipeline(Job.STORAGE, parameters, StoragePipeline.DEFAULT_GROUP).tableDefinitions();

        assertThat(tables).hasSize(3);
        assertThat(tables.get(0)).contains("TABLE telemetry", "'group' = 'chosen'", "'job' = 'storage'");
        assertThat(tables.get(1)).contains("'clickhouse-password' = 'a''$1\\b'", "'batch-size' = '1000'");
        assertThat(tables.get(2)).contains("TABLE rejected_records", "'dlq-topic' = 'telemetry.dlq'");
    }

    @Test
    void studioAlertsUseAnIsolatedGroupAndNoStorageSettings() {
        var parameters = PipelineOptions.parameters(new String[0],
                Map.of("ALERT_GROUP", "production", "CLICKHOUSE_PASSWORD", "only-for-storage"), null);
        var tables = new SqlPipeline(Job.ALERTS, parameters, "studio-session").tableDefinitions();

        assertThat(tables).hasSize(3).allSatisfy(ddl ->
                assertThat(ddl).doesNotContain("production", "only-for-storage", "clickhouse", "${"));
        assertThat(tables.get(0)).contains("TABLE telemetry", "'group' = 'studio-session'", "'job' = 'alerts'");
        assertThat(tables.get(1)).contains("TABLE vehicle_alerts");
        assertThat(tables.get(2)).contains("TABLE odd_alerts");
    }

    @Test
    void jarAndStudioResolveTheSameAlertJob() {
        assertThat(Job.parse("alert")).isEqualTo(Job.ALERTS);
        assertThat(Job.parse("alerts")).isEqualTo(Job.ALERTS);
        assertThat(Job.parse("storage")).isEqualTo(Job.STORAGE);
        assertThatThrownBy(() -> Job.parse("combined")).isInstanceOf(IllegalArgumentException.class);
    }
}
