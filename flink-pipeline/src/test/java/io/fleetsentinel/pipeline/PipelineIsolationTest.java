package io.fleetsentinel.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;

class PipelineIsolationTest {

    private static final ParameterTool ALERT_PARAMETERS = ParameterTool.fromMap(Map.of(
            "bootstrap", "unused:9092",
            "topic", "telemetry.records",
            "alert-topic", "fleet.alerts",
            "odd-bounds", "test=0.0,1.0,0.0,1.0;second=2.0,3.0,2.0,3.0"));

    @Test
    void alertGraphHasNoClickHouseSink() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        AlertPipeline.build(env, ALERT_PARAMETERS);

        assertThat(env.getCheckpointConfig().getCheckpointInterval()).isEqualTo(10_000);
        var graph = env.getStreamGraph();
        assertThat(graph.getSourceIDs()).hasSize(1);
        assertThat(graph.getStreamNodes()).extracting(StreamNode::getTransformationUID)
                .contains("odd-boundary", "vehicle-monitor-v1", "odd-alerts-kafka", "alerts-kafka");
        assertThat(graph.getStreamingPlanAsJSON())
                .contains("kafka-alert-input", "dedup", "odd-boundary", "vehicle-monitor", "alerts-kafka")
                .doesNotContain("clickhouse", "kafka-storage-input", "Sink: dlq");
    }

    @Test
    void storageGraphHasNoAlertOperators() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        StoragePipeline.build(env, ParameterTool.fromMap(Map.of(
                "bootstrap", "unused:9092",
                "topic", "telemetry.records",
                "checkpoint-ms", "6000",
                "clickhouse", "jdbc:ch://unused:8123/fleet")));

        assertThat(env.getCheckpointConfig().getCheckpointInterval()).isEqualTo(6_000);
        assertThat(env.getCheckpointConfig().getMinPauseBetweenCheckpoints()).isEqualTo(3_000);
        var graph = env.getStreamGraph();
        assertThat(graph.getSourceIDs()).hasSize(1);
        assertThat(graph.getStreamNodes()).extracting(StreamNode::getTransformationUID)
                .contains("kafka-source", "dedup", "clickhouse", "dlq");
        assertThat(graph.getStreamingPlanAsJSON())
                .contains("kafka-storage-input", "dedup", "clickhouse", "dlq")
                .doesNotContain("alerts-kafka", "odd-boundary", "vehicle-monitor");
    }

    @Test
    void jobsUseIndependentConsumerGroupsByDefault() {
        assertThat(AlertPipeline.DEFAULT_GROUP)
                .isNotEqualTo(StoragePipeline.DEFAULT_GROUP);
    }
}
