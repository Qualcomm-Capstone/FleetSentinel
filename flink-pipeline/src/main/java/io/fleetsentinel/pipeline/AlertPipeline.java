package io.fleetsentinel.pipeline;

import io.fleetsentinel.pipeline.alert.AlertEvent;
import io.fleetsentinel.pipeline.alert.AlertJsonSerializationSchema;
import io.fleetsentinel.pipeline.alert.GeoBounds;
import io.fleetsentinel.pipeline.alert.OddBoundaryFunction;
import io.fleetsentinel.pipeline.alert.VehicleMonitorFunction;
import io.fleetsentinel.pipeline.model.Decoded;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.ParameterTool;

/** Latency-sensitive alert job. It has no ClickHouse dependency or shared checkpoint. */
public final class AlertPipeline {

    public static final String JOB_NAME = "fleetsentinel-alerts";
    public static final String DEFAULT_GROUP = "fleetsentinel-alerts";

    private AlertPipeline() {
    }

    public static void main(String[] args) throws Exception {
        ParameterTool parameters = SqlPipeline.parameters(args, System.getenv(), "ALERT_GROUP");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        build(env, parameters);
        env.execute(JOB_NAME);
    }

    static void build(StreamExecutionEnvironment env, ParameterTool parameters) {
        SqlPipeline.attach(env, parameters, "alerts", DEFAULT_GROUP);
    }

    static DataStreamSink<AlertEvent> monitor(DataStream<Decoded> decoded, ParameterTool parameters) {
        String role = parameters.getRequired("role");
        KeyedProcessFunction<String, Decoded, AlertEvent> detector = switch (role) {
            case "odd-boundary" -> new OddBoundaryFunction(
                    GeoBounds.parseAll(parameters.getRequired("odd-bounds")),
                    parameters.getLong("odd-sustained-ms"));
            case "vehicle-monitor" -> new VehicleMonitorFunction(
                    parameters.getLong("stop-after-ms"), parameters.getLong("monitor-stale-ms"));
            default -> throw new IllegalArgumentException("Unknown alert detector " + role);
        };
        boolean odd = role.equals("odd-boundary");
        return decoded.keyBy(Decoded::vehicleId, Types.STRING)
                .process(detector)
                .name(role)
                .uid(odd ? "odd-boundary" : "vehicle-monitor-v1")
                .sinkTo(KafkaSink.<AlertEvent>builder()
                        .setBootstrapServers(parameters.getRequired("bootstrap"))
                        .setRecordSerializer(KafkaRecordSerializationSchema.<AlertEvent>builder()
                                .setTopic(parameters.getRequired("alert-topic"))
                                .setKeySerializationSchema(event ->
                                        event.vehicleId().getBytes(StandardCharsets.UTF_8))
                                .setValueSerializationSchema(new AlertJsonSerializationSchema())
                                .build())
                        // Checkpoint 완료까지 경보를 숨기지 않는다. 안정적인 eventId로 중복을 제거한다.
                        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                        .build())
                .name("alerts-kafka")
                .uid(odd ? "odd-alerts-kafka" : "alerts-kafka");
    }
}
