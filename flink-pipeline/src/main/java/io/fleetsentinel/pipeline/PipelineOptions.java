package io.fleetsentinel.pipeline;

import io.fleetsentinel.pipeline.dedup.SeqWindow;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.util.ParameterTool;

/** SQL 템플릿의 기본값과 fleet 커넥터가 허용하는 설정 이름을 한 곳에서 관리한다. */
final class PipelineOptions {
    private PipelineOptions() {}

    // Gateway에서 테이블을 직접 등록해도 JAR 실행과 같은 Kafka 기본값을 쓴다.
    static final String DEFAULT_BOOTSTRAP = "localhost:29092";
    static final String DEFAULT_TOPIC = "telemetry.records";
    static final String DEFAULT_DLQ_TOPIC = "telemetry.dlq";

    private static final String LOCAL_ODD_BOUNDS =
            "singapore-onenorth=1.2980,1.2990,103.7882,103.7887;boston-seaport=42.3445,42.3518,-71.0507,-71.0341";

    record Setting(String option, String variable, String fallback) {}

    static final List<Setting> TABLE_SETTINGS = List.of(
            new Setting("bootstrap", "KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP),
            new Setting("topic", "KAFKA_TOPIC_RECORDS", DEFAULT_TOPIC),
            new Setting("dedup-window", "DEDUP_WINDOW", Integer.toString(SeqWindow.DEFAULT_WINDOW)),
            new Setting("alert-topic", "ALERT_TOPIC", "fleet.alerts"),
            new Setting("odd-bounds", "ODD_BOUNDS", LOCAL_ODD_BOUNDS),
            new Setting("odd-sustained-ms", "ODD_SUSTAINED_MS", "30000"),
            new Setting("stop-after-ms", "STOP_AFTER_MS", "30000"),
            new Setting("monitor-stale-ms", "MONITOR_STALE_MS", "5000"),
            new Setting("clickhouse", "CLICKHOUSE_URL", "jdbc:ch://localhost:8124/fleet"),
            new Setting("clickhouse-user", "CLICKHOUSE_USER", "fleet"),
            new Setting("clickhouse-password", "CLICKHOUSE_PASSWORD", "fleet"),
            new Setting("batch-size", "BATCH_SIZE", "1000"),
            new Setting("dlq-topic", "KAFKA_TOPIC_DLQ", DEFAULT_DLQ_TOPIC));

    static ParameterTool parameters(String[] args, Map<String, String> environment, String groupVariable) {
        var options = new HashMap<String, String>();
        for (var setting : TABLE_SETTINGS) {
            putIfPresent(options, setting.option(), environment.get(setting.variable()));
        }
        // 체크포인트 간격은 작업 전체의 설정이므로 테이블 커넥터에는 전달하지 않는다.
        putIfPresent(options, "checkpoint-ms", environment.get("CHECKPOINT_MS"));
        if (groupVariable != null) putIfPresent(options, "group", environment.get(groupVariable));

        // 명령행 인수가 환경 변수보다 우선한다. 빈 환경 변수는 기본값을 덮어쓰지 않는다.
        options.putAll(ParameterTool.fromArgs(args).toMap());
        return ParameterTool.fromMap(options);
    }

    private static void putIfPresent(Map<String, String> options, String key, String value) {
        if (value != null && !value.isBlank()) options.put(key, value);
    }
}
