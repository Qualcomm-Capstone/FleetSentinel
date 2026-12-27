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

/** 위치와 운행 상태를 차량별로 추적하고 상태가 바뀔 때 경보를 발행한다. */
public final class AlertPipeline {
    public static final String JOB_NAME = "fleetsentinel-alerts";
    public static final String DEFAULT_GROUP = JOB_NAME;

    private AlertPipeline() {}

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        build(env, PipelineOptions.parameters(args, System.getenv(), "ALERT_GROUP"));
        env.execute(JOB_NAME);
    }

    static void build(StreamExecutionEnvironment env, ParameterTool parameters) {
        new SqlPipeline(SqlPipeline.Job.ALERTS, parameters, DEFAULT_GROUP).attach(env);
    }

    static DataStreamSink<AlertEvent> oddBoundary(DataStream<Decoded> decoded, ParameterTool parameters) {
        var detector = new OddBoundaryFunction(
                GeoBounds.parseAll(parameters.getRequired("odd-bounds")), parameters.getLong("odd-sustained-ms"));
        return monitor(decoded, parameters, detector, "odd-boundary", "odd-alerts-kafka");
    }

    static DataStreamSink<AlertEvent> vehicleMonitor(DataStream<Decoded> decoded, ParameterTool parameters) {
        var detector = new VehicleMonitorFunction(
                parameters.getLong("stop-after-ms"), parameters.getLong("monitor-stale-ms"));
        return monitor(decoded, parameters, detector, "vehicle-monitor-v1", "alerts-kafka");
    }

    private static DataStreamSink<AlertEvent> monitor(
            DataStream<Decoded> decoded, ParameterTool parameters,
            KeyedProcessFunction<String, Decoded, AlertEvent> detector, String detectorUid, String sinkUid) {
        // 체크포인트 복구를 위해 탐지기와 Kafka 출력의 기존 UID를 각각 유지한다.
        return decoded.keyBy(Decoded::vehicleId, Types.STRING)
                .process(detector)
                .name(parameters.getRequired("role"))
                .uid(detectorUid)
                .sinkTo(alertSink(parameters))
                .name("alerts-kafka")
                .uid(sinkUid);
    }

    private static KafkaSink<AlertEvent> alertSink(ParameterTool parameters) {
        var serializer = KafkaRecordSerializationSchema.<AlertEvent>builder()
                .setTopic(parameters.getRequired("alert-topic"))
                .setKeySerializationSchema(event -> event.vehicleId().getBytes(StandardCharsets.UTF_8))
                .setValueSerializationSchema(new AlertJsonSerializationSchema())
                .build();

        // 체크포인트가 끝나기 전에 경보를 전달한다. 재전송된 경보는 수신 측에서 eventId로 구별한다.
        return KafkaSink.<AlertEvent>builder()
                .setBootstrapServers(parameters.getRequired("bootstrap"))
                .setRecordSerializer(serializer)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
