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

/** 경보와 저장 작업에서 공통으로 사용하는 Kafka 입력, 검증, 중복 제거를 연결한다. */
public final class PipelineSupport {

    public static final OutputTag<DlqRecord> DLQ =
            new OutputTag<>("dlq", TypeInformation.of(DlqRecord.class));

    private PipelineSupport() {}

    static void configureCheckpoints(StreamExecutionEnvironment env, long checkpointMs) {
        env.enableCheckpointing(checkpointMs);
        CheckpointConfig checkpoint = env.getCheckpointConfig();
        // 저장이 오래 걸려도 다음 체크포인트 전까지 처리 시간을 확보한다.
        checkpoint.setMinPauseBetweenCheckpoints(checkpointMs / 2);
        checkpoint.setCheckpointTimeout(Duration.ofMinutes(5).toMillis());
        checkpoint.setTolerableCheckpointFailureNumber(3);
        checkpoint.setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    }

    static SingleOutputStreamOperator<Decoded> decoded(
            StreamExecutionEnvironment env, ParameterTool parameters, SqlPipeline.Job job) {
        boolean storage = job == SqlPipeline.Job.STORAGE;
        String bootstrap = parameters.get("bootstrap", PipelineOptions.DEFAULT_BOOTSTRAP);
        String sourceName = storage ? "kafka-storage-input" : "kafka-alert-input";

        KafkaSource<Envelope> source = KafkaSource.<Envelope>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(parameters.get("topic", PipelineOptions.DEFAULT_TOPIC))
                .setGroupId(parameters.getRequired("group"))
                // 작업별로 마지막 커밋 위치에서 재개한다. 커밋이 없으면 보관 중인 첫 레코드부터 읽는다.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(storage ? new EnvelopeDeserializer() : EnvelopeDeserializer.forAlerts())
                .build();

        // 중복은 순번으로, 미수신은 처리 시각으로 판단하므로 이벤트 시각 워터마크를 기다리지 않는다.
        var raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), sourceName)
                .uid("kafka-source");

        return raw.process(new DecodeFunction())
                .name("decode-validate-derive")
                .uid("decode");
    }

    static SingleOutputStreamOperator<Decoded> deduplicate(
            SingleOutputStreamOperator<Decoded> validated, ParameterTool parameters) {
        // 검증을 통과한 기록만 순번을 점유한다. 실패한 기록의 재전송은 같은 순번으로 들어올 수 있다.
        return validated.keyBy(Decoded::dedupKey, Types.STRING)
                .process(new DedupFunction(parameters.getInt("dedup-window", SeqWindow.DEFAULT_WINDOW)))
                .name("dedup")
                .uid("dedup");
    }

    static DataStreamSink<byte[]> addDlqSink(DataStream<byte[]> rejected, ParameterTool parameters) {
        // 저장 SQL은 이미 직렬화된 DlqEnvelope를 넘긴다. 본문은 그대로 두고 형식 헤더만 추가한다.
        var serializer = KafkaRecordSerializationSchema.<byte[]>builder()
                .setTopic(parameters.get("dlq-topic", PipelineOptions.DEFAULT_DLQ_TOPIC))
                .setValueSerializationSchema(new ByteArraySchema())
                .setHeaderProvider(failure -> new RecordHeaders().add("payload_format", "protobuf-v1".getBytes(UTF_8)))
                .build();
        var sink = KafkaSink.<byte[]>builder()
                .setBootstrapServers(parameters.get("bootstrap", PipelineOptions.DEFAULT_BOOTSTRAP))
                .setRecordSerializer(serializer)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
        return rejected.sinkTo(sink).name("dlq").uid("dlq");
    }
}
