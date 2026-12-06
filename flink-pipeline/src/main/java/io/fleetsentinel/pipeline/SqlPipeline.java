package io.fleetsentinel.pipeline;

import io.fleetsentinel.pipeline.dedup.SeqWindow;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.ParameterTool;

/** SQL Gateway and both JAR entry points share the same source, sink and job definitions. */
public final class SqlPipeline {
    private static final Pattern OPTION = Pattern.compile("[$]\\{([a-z-]+)}");

    private SqlPipeline() {}

    static void attach(StreamExecutionEnvironment env, ParameterTool args, String job, String defaultGroup) {
        PipelineSupport.configureCheckpoints(env, args);
        var tables = StreamTableEnvironment.create(env);
        register(args, job, defaultGroup, tables::executeSql);
        var statements = tables.createStatementSet();
        // Gateway runs the entire statement set. The Java bridge attaches each INSERT to one graph.
        String sql = read("jobs/" + job + ".sql")
                .replaceFirst("(?is)^EXECUTE STATEMENT SET\\s+BEGIN\\s+", "")
                .replaceFirst("(?is)\\s+END;$", "");
        for (String insert : sql.split("(?m);[ \\t]*$")) {
            statements.addInsertSql(insert.strip());
        }
        statements.attachAsDataStream();
    }

    /** Print only local session setup. Each Studio session uses an independent Kafka group. */
    public static void main(String[] args) {
        var parameters = ParameterTool.fromArgs(args);
        String job = parameters.getRequired("job");
        if (!job.equals("storage") && !job.equals("alerts")) {
            throw new IllegalArgumentException("Use --job storage or --job alerts");
        }
        System.out.println("ADD JAR 'file:///jars/fleetsentinel.jar';");
        register(parameters, job, "studio-" + java.util.UUID.randomUUID(), System.out::println);
    }

    private static void register(ParameterTool args, String job, String group, Consumer<String> execute) {
        var options = new HashMap<>(args.toMap());
        options.put("job", job);
        options.putIfAbsent("group", group);
        options.putIfAbsent("bootstrap", "localhost:29092");
        options.putIfAbsent("topic", "telemetry.records");
        options.putIfAbsent("dedup-window", Integer.toString(SeqWindow.DEFAULT_WINDOW));
        execute.accept(ddl("sources/telemetry.sql", options));
        if (job.equals("storage")) {
            options.putIfAbsent("clickhouse", "jdbc:ch://localhost:8124/fleet");
            options.putIfAbsent("clickhouse-user", "fleet");
            options.putIfAbsent("clickhouse-password", "fleet");
            options.putIfAbsent("batch-size", "1000");
            options.putIfAbsent("dlq-topic", "telemetry.dlq");
            execute.accept(ddl("sinks/clickhouse.sql", options));
            execute.accept(ddl("sinks/dlq.sql", options));
        } else {
            options.putIfAbsent("alert-topic", "fleet.alerts");
            options.putIfAbsent("odd-sustained-ms", "30000");
            options.putIfAbsent("stop-after-ms", "30000");
            options.putIfAbsent("monitor-stale-ms", "5000");
            execute.accept(ddl("sinks/alerts.sql", options));
            execute.accept(ddl("sinks/odd.sql", options));
        }
    }

    private static String ddl(String file, Map<String, String> options) {
        return OPTION.matcher(read(file)).replaceAll(match -> {
            if (match.group(1).equals("observation-type")) {
                return Matcher.quoteReplacement(TelemetryRow.observationType().asSerializableString());
            }
            String value = options.get(match.group(1));
            if (value == null) throw new IllegalArgumentException("Missing --" + match.group(1));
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
