package io.fleetsentinel.pipeline;

import io.fleetsentinel.pipeline.model.Decoded;
import io.fleetsentinel.pipeline.model.DlqRecord;
import java.util.HashSet;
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

/** SQL 테이블의 role을 실제 Kafka 입력과 경보·저장 연산자에 연결한다. */
public final class FleetTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {
    private static ConfigOption<String> option(String key) {
        return ConfigOptions.key(key).stringType().noDefaultValue();
    }

    @Override public String factoryIdentifier() { return "fleet"; }
    @Override public Set<ConfigOption<?>> requiredOptions() { return Set.of(option("role")); }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        var options = new HashSet<ConfigOption<?>>();
        options.add(option("job"));
        options.add(option("group"));
        for (var setting : PipelineOptions.TABLE_SETTINGS) options.add(option(setting.option()));
        return options;
    }

    private ParameterTool options(Context context) {
        FactoryUtil.createTableFactoryHelper(this, context).validate();
        return ParameterTool.fromMap(context.getCatalogTable().getOptions());
    }

    private RowType schema(Context context, String role) {
        var physical = context.getCatalogTable().getResolvedSchema().toPhysicalRowDataType();
        var type = (RowType) physical.getLogicalType();
        // DLQ 테이블에는 payload만 있고 나머지 테이블은 telemetry의 전체 열을 받는다.
        TelemetryRow.validate(type, role.equals("dlq"));
        return type;
    }

    @Override
    public ScanTableSource createDynamicTableSource(Context context) {
        var args = options(context);
        String role = args.getRequired("role");
        if (!role.equals("telemetry")) throw new ValidationException("Expected telemetry source");
        var job = SqlPipeline.Job.parse(args.getRequired("job"));
        return new Source(args, schema(context, role), job);
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        var args = options(context);
        String role = args.getRequired("role");
        schema(context, role);
        return new Sink(args);
    }

    private record Source(ParameterTool args, RowType type, SqlPipeline.Job job)
            implements ScanTableSource, DataStreamScanProvider {
        @Override public Source copy() { return new Source(args, type, job); }
        @Override public String asSummaryString() { return "fleet-telemetry"; }
        @Override public ChangelogMode getChangelogMode() { return ChangelogMode.insertOnly(); }
        @Override public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) { return this; }
        @Override public boolean isBounded() { return false; }

        @Override public DataStream<RowData> produceDataStream(ProviderContext context, StreamExecutionEnvironment env) {
            var decoded = PipelineSupport.decoded(env, args, job);
            var observations = PipelineSupport.deduplicate(decoded, args);
            if (job == SqlPipeline.Job.ALERTS) {
                return observations.map(TelemetryRow::observation, InternalTypeInfo.of(type));
            }

            // 저장 작업만 검증 실패 기록을 합친다. storage.sql이 kind에 따라 ClickHouse와 DLQ로 나눈다.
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
                // SELECT payload로 열 하나만 남았으므로 원본 테이블에서의 위치와 다르다.
                var rejected = input.map(row -> row.getBinary(0), TypeInformation.of(byte[].class));
                return PipelineSupport.addDlqSink(rejected, args);
            }
            var observations = input.map(
                    TelemetryRow.extractObservation(),
                    TypeInformation.of(Decoded.class));
            return switch (role) {
                case "odd-boundary" -> AlertPipeline.oddBoundary(observations, args);
                case "vehicle-monitor" -> AlertPipeline.vehicleMonitor(observations, args);
                case "clickhouse" -> StoragePipeline.store(observations, args);
                default -> throw new ValidationException("Unknown fleet sink role: " + role);
            };
        }
    }
}
