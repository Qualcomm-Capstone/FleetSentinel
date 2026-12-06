package io.fleetsentinel.pipeline;

import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.DlqRecord;
import io.fleetsentinel.pipeline.sink.ClickHouseSink;
import java.util.Set;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.CoMapFunction;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.sink.DataStreamSinkProvider;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.ParameterTool;

/** Fleet SQL tables use the same stateful operators when submitted by JAR or by the SQL Gateway. */
public final class FleetTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {
    private static ConfigOption<String> option(String key) {
        return ConfigOptions.key(key).stringType().noDefaultValue();
    }

    @Override public String factoryIdentifier() { return "fleet"; }
    @Override public Set<ConfigOption<?>> requiredOptions() { return Set.of(option("role")); }
    @Override public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(option("bootstrap"), option("topic"), option("group"), option("dedup-window"),
                option("job"), option("clickhouse"), option("clickhouse-user"), option("clickhouse-password"),
                option("batch-size"), option("dlq-topic"), option("alert-topic"), option("odd-bounds"),
                option("odd-sustained-ms"), option("stop-after-ms"), option("monitor-stale-ms"));
    }

    private ParameterTool options(Context context) {
        FactoryUtil.createTableFactoryHelper(this, context).validate();
        return ParameterTool.fromMap(context.getCatalogTable().getOptions());
    }

    private RowType schema(Context context, boolean dlq) {
        var physical = context.getCatalogTable().getResolvedSchema().toPhysicalRowDataType();
        var type = (RowType) physical.getLogicalType();
        TelemetryRow.validate(type, dlq);
        return type;
    }

    @Override public ScanTableSource createDynamicTableSource(Context context) {
        var args = options(context);
        if (!args.getRequired("role").equals("telemetry")) throw new ValidationException("Expected telemetry source");
        if (!Set.of("alerts", "storage").contains(args.getRequired("job"))) {
            throw new ValidationException("Expected job 'alerts' or 'storage'");
        }
        return new Source(args, schema(context, false));
    }

    @Override public DynamicTableSink createDynamicTableSink(Context context) {
        var args = options(context);
        schema(context, args.getRequired("role").equals("dlq"));
        return new Sink(args);
    }

    private record Source(ParameterTool args, RowType type) implements ScanTableSource, DataStreamScanProvider {
        @Override public Source copy() { return new Source(args, type); }
        @Override public String asSummaryString() { return "fleet-telemetry"; }
        @Override public ChangelogMode getChangelogMode() { return ChangelogMode.insertOnly(); }
        @Override public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) { return this; }
        @Override public boolean isBounded() { return false; }

        @Override public DataStream<RowData> produceDataStream(ProviderContext context, StreamExecutionEnvironment env) {
            boolean storage = args.getRequired("job").equals("storage");
            var decoded = PipelineSupport.decoded(env, args, storage);
            var observations = PipelineSupport.deduplicate(decoded, args);
            if (!storage) return observations.map(TelemetryRow::observation, InternalTypeInfo.of(type));
            return observations.connect(decoded.getSideOutput(PipelineSupport.DLQ))
                    .map(new StorageRows(), InternalTypeInfo.of(type)).name("storage-rows");
        }
    }

    private static final class StorageRows implements CoMapFunction<Decoded, DlqRecord, RowData> {
        private final DlqSerializationSchema serializer = new DlqSerializationSchema();
        @Override public RowData map1(Decoded row) { return TelemetryRow.observation(row); }
        @Override public RowData map2(DlqRecord failure) { return TelemetryRow.failure(serializer.serialize(failure)); }
    }

    private record Sink(ParameterTool args) implements DynamicTableSink, DataStreamSinkProvider {
        @Override public Sink copy() { return new Sink(args); }
        @Override public String asSummaryString() { return "fleet-" + args.getRequired("role"); }
        @Override public ChangelogMode getChangelogMode(ChangelogMode requested) { return ChangelogMode.insertOnly(); }
        @Override public SinkRuntimeProvider getSinkRuntimeProvider(Context context) { return this; }

        @Override public DataStreamSink<?> consumeDataStream(ProviderContext context, DataStream<RowData> input) {
            String role = args.getRequired("role");
            if (role.equals("dlq")) {
                var rejected = input.map(row -> row.getBinary(0), TypeInformation.of(byte[].class));
                return PipelineSupport.addDlqSink(rejected, args);
            }
            var observations = input.map(
                    TelemetryRow.extractObservation(),
                    TypeInformation.of(Decoded.class));
            return switch (role) {
                case "odd-boundary", "vehicle-monitor" -> AlertPipeline.monitor(observations, args);
                case "clickhouse" -> observations.addSink(new ClickHouseSink(
                        args.getRequired("clickhouse"), args.getRequired("clickhouse-user"),
                        args.getRequired("clickhouse-password"), args.getInt("batch-size")))
                        .name("clickhouse").uid("clickhouse");
                default -> throw new IllegalArgumentException("Unknown fleet sink role");
            };
        }
    }
}
