package io.fleetsentinel.pipeline;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fleetsentinel.pipeline.dedup.DedupFunction;
import io.fleetsentinel.pipeline.dedup.SeqWindow;
import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.DlqRecord;
import io.fleetsentinel.pipeline.model.Envelope;
import io.fleetsentinel.pipeline.transform.DecodeFunction;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.ByteArraySchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.ParameterTool;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.header.internals.RecordHeaders;

/** Shared, deterministic topology construction for the independently deployed jobs. */
public final class PipelineSupport {

    public static final OutputTag<DlqRecord> DLQ =
            new OutputTag<>("dlq", TypeInformation.of(DlqRecord.class));

    private PipelineSupport() {
    }

    public static void configureCheckpoints(
            StreamExecutionEnvironment env, ParameterTool parameters) {
        long checkpointMs = parameters.getLong("checkpoint-ms", 10_000);
        env.enableCheckpointing(checkpointMs);
        CheckpointConfig checkpoint = env.getCheckpointConfig();
        checkpoint.setMinPauseBetweenCheckpoints(checkpointMs / 2);
        checkpoint.setCheckpointTimeout(Duration.ofMinutes(5).toMillis());
        checkpoint.setTolerableCheckpointFailureNumber(3);
        checkpoint.setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    }

    public static SingleOutputStreamOperator<Decoded> decoded(
            StreamExecutionEnvironment env,
            ParameterTool parameters,
            boolean storage) {
        String bootstrap = parameters.get("bootstrap", "localhost:29092");
        String sourceName = storage ? "kafka-storage-input" : "kafka-alert-input";

        KafkaSource<Envelope> source = KafkaSource.<Envelope>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(parameters.get("topic", "telemetry.records"))
                .setGroupId(parameters.getRequired("group"))
                // Resume the independent consumer group after redeploy. Only a brand-new group
                // falls back to the retained log's earliest offset.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(storage ? new EnvelopeDeserializer() : EnvelopeDeserializer.forAlerts())
                .build();

        DataStream<Envelope> raw = env.fromSource(
                        source, WatermarkStrategy.noWatermarks(), sourceName)
                .uid("kafka-source");

        return raw.process(new DecodeFunction())
                .name("decode-validate-derive")
                .uid("decode");
    }

    static SingleOutputStreamOperator<Decoded> deduplicate(
            SingleOutputStreamOperator<Decoded> validated, ParameterTool parameters) {
        return validated.keyBy(Decoded::dedupKey, Types.STRING)
                .process(new DedupFunction(parameters.getInt("dedup-window", SeqWindow.DEFAULT_WINDOW)))
                .name("dedup")
                .uid("dedup");
    }

    static DataStreamSink<byte[]> addDlqSink(DataStream<byte[]> rejected, ParameterTool parameters) {
        return rejected.sinkTo(KafkaSink.<byte[]>builder()
                        .setBootstrapServers(parameters.get("bootstrap", "localhost:29092"))
                        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                                .setTopic(parameters.get("dlq-topic", "telemetry.dlq"))
                                .setValueSerializationSchema(new ByteArraySchema())
                                .setHeaderProvider(failure -> new RecordHeaders()
                                        .add("payload_format", "protobuf-v1".getBytes(UTF_8)))
                                .build())
                        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                        .build())
                .name("dlq")
                .uid("dlq");
    }
}
