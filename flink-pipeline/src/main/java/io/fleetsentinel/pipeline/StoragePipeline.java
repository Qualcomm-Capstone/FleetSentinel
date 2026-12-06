package io.fleetsentinel.pipeline;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;

/** Throughput-oriented ClickHouse storage job, isolated from the alert SLO. */
public final class StoragePipeline {

    public static final String JOB_NAME = "fleetsentinel-storage";
    public static final String DEFAULT_GROUP = "fleetsentinel-storage";

    private StoragePipeline() {
    }

    public static void main(String[] args) throws Exception {
        ParameterTool parameters = SqlPipeline.parameters(args, System.getenv(), "STORAGE_GROUP");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        build(env, parameters);
        env.execute(JOB_NAME);
    }

    static void build(StreamExecutionEnvironment env, ParameterTool parameters) {
        SqlPipeline.attach(env, parameters, "storage", DEFAULT_GROUP);
    }
}
