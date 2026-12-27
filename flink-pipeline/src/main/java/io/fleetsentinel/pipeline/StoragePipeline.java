package io.fleetsentinel.pipeline;

import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.sink.ClickHouseSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;

/** 저장 지연이 실시간 경보로 전파되지 않도록 별도 작업으로 실행한다. */
public final class StoragePipeline {
    public static final String JOB_NAME = "fleetsentinel-storage";
    public static final String DEFAULT_GROUP = JOB_NAME;

    private StoragePipeline() {}

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        build(env, PipelineOptions.parameters(args, System.getenv(), "STORAGE_GROUP"));
        env.execute(JOB_NAME);
    }

    static void build(StreamExecutionEnvironment env, ParameterTool parameters) {
        new SqlPipeline(SqlPipeline.Job.STORAGE, parameters, DEFAULT_GROUP).attach(env);
    }

    static DataStreamSink<Decoded> store(DataStream<Decoded> observations, ParameterTool parameters) {
        var sink = new ClickHouseSink(
                parameters.getRequired("clickhouse"),
                parameters.getRequired("clickhouse-user"),
                parameters.getRequired("clickhouse-password"),
                parameters.getInt("batch-size"));
        return observations.addSink(sink).name("clickhouse").uid("clickhouse");
    }
}
