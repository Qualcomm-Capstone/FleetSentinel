package io.fleetsentinel.pipeline;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.ParameterTool;

/** JAR 실행과 SQL Gateway가 같은 테이블 정의와 INSERT 문을 사용한다. */
public final class SqlPipeline {
    // 같은 Kafka 토픽을 읽지만 저장과 경보는 소비 위치와 체크포인트를 따로 관리한다.
    enum Job {
        STORAGE("storage", List.of("clickhouse", "dlq")),
        ALERTS("alerts", List.of("alerts", "odd"));

        final String id;
        final List<String> sinks;

        Job(String id, List<String> sinks) {
            this.id = id;
            this.sinks = sinks;
        }

        static Job parse(String name) {
            // 기존 JAR 명령은 alert, SQL 파일과 Studio 명령은 alerts를 쓴다.
            return switch (name) {
                case "alert", "alerts" -> ALERTS;
                case "storage" -> STORAGE;
                default -> throw new IllegalArgumentException("Unknown Flink job: " + name);
            };
        }
    }

    // SQL 파일에서 ${...}로 표시한 자리만 치환한다.
    private static final Pattern OPTION = Pattern.compile("[$]\\{([a-z-]+)}");

    private final Job job;
    private final Map<String, String> options;
    private final long checkpointMs;

    SqlPipeline(Job job, ParameterTool parameters, String defaultGroup) {
        this.job = job;
        this.checkpointMs = parameters.getLong("checkpoint-ms", 10_000);
        this.options = new HashMap<>(parameters.toMap());
        // 실행할 SQL 파일과 Kafka 입력 모드는 진입점에서 선택한 작업으로 고정한다.
        options.put("job", job.id);
        options.putIfAbsent("group", defaultGroup);
        for (var setting : PipelineOptions.TABLE_SETTINGS) options.putIfAbsent(setting.option(), setting.fallback());
    }

    void attach(StreamExecutionEnvironment env) {
        PipelineSupport.configureCheckpoints(env, checkpointMs);
        var tables = StreamTableEnvironment.create(env);
        tableDefinitions().forEach(tables::executeSql);

        // 모든 INSERT를 한 번에 계획해야 두 출력이 같은 Kafka 소스와 중복 제거 상태를 공유한다.
        var statements = tables.createStatementSet();
        for (String insert : inserts()) statements.addInsertSql(insert);
        statements.attachAsDataStream();
    }

    /** Studio에서는 테이블 등록문만 출력한다. 운영 잡의 소비 위치를 옮기지 않도록 새 그룹을 쓴다. */
    public static void main(String[] args) {
        var parameters = PipelineOptions.parameters(args, System.getenv(), null);
        var job = Job.parse(parameters.getRequired("job"));
        var pipeline = new SqlPipeline(job, parameters, "studio-" + UUID.randomUUID());
        System.out.println("ADD JAR 'file:///jars/fleetsentinel.jar';");
        pipeline.tableDefinitions().forEach(System.out::println);
    }

    List<String> tableDefinitions() {
        // 싱크가 LIKE telemetry로 스키마를 복사하므로 소스를 먼저 등록한다.
        var definitions = new ArrayList<String>();
        definitions.add(ddl("sources/telemetry.sql"));
        for (String sink : job.sinks) definitions.add(ddl("sinks/" + sink + ".sql"));
        return definitions;
    }

    private List<String> inserts() {
        // Gateway는 STATEMENT SET 전체를 받지만 Java API는 INSERT를 한 문장씩 받는다.
        // 저장소의 두 SQL 파일은 각 INSERT의 마지막 줄에서만 세미콜론을 쓴다.
        String sql = read("jobs/" + job.id + ".sql");
        String body = sql.replaceFirst("(?is)^EXECUTE STATEMENT SET\\s+BEGIN\\s+", "")
                .replaceFirst("(?is)\\s+END;$", "");
        return Arrays.stream(body.split("(?m);[ \\t]*$")).map(String::strip).toList();
    }

    private String ddl(String file) {
        return OPTION.matcher(read(file)).replaceAll(match -> {
            String key = match.group(1);
            // RAW 타입은 SQL 구문이다. 따옴표로 감싼 연결 설정과 구분해 삽입한다.
            if (key.equals("observation-type")) {
                return Matcher.quoteReplacement(TelemetryRow.observationType().asSerializableString());
            }
            String value = options.get(key);
            if (value == null) throw new IllegalArgumentException("Missing --" + key);
            // SQL 문자열의 작은따옴표와 정규식 치환의 달러·역슬래시를 각각 이스케이프한다.
            return Matcher.quoteReplacement(value.replace("'", "''"));
        });
    }

    private static String read(String file) {
        try (var stream = SqlPipeline.class.getResourceAsStream("/" + file)) {
            if (stream == null) throw new IllegalStateException("Missing SQL resource " + file);
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8).strip();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
