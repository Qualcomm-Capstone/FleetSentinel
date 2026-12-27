package io.fleetsentinel.pipeline.sink;

import io.fleetsentinel.pipeline.model.Decoded;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ScheduledFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;

/** 작은 INSERT가 쌓이지 않도록 행을 모아 ClickHouse 테이블별로 한 번씩 쓴다. */
@Slf4j
public class ClickHouseSink extends RichSinkFunction<Decoded> implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;
    private static final long MAX_BATCH_WAIT_MS = 500;

    private final String url;
    private final String user;
    private final String password;
    private final int batchSize;

    private enum Flush { batch, timer, checkpoint, close }
    private record Writes(Counter rows, Counter calls, Counter nanos, Counter errors) {}
    private transient EnumMap<Flush, Writes> writes;
    private transient Connection conn;
    private transient EnumMap<Decoded.Kind, List<Decoded>> batches;
    private transient int bufferedRows;
    private transient ProcessingTimeService clock;
    private transient ScheduledFuture<?> flushTimer;
    private transient long flushDeadline;

    public ClickHouseSink(String url, String user, String password, int batchSize) {
        if (batchSize <= 0) throw new IllegalArgumentException("batch-size는 0보다 커야 한다: " + batchSize);
        this.url = url;
        this.user = user;
        this.password = password;
        this.batchSize = batchSize;
    }

    @Override
    public void open(OpenContext ctx) throws Exception {
        clock = ((StreamingRuntimeContext) getRuntimeContext()).getProcessingTimeService();
        batches = new EnumMap<>(Decoded.Kind.class);
        for (Decoded.Kind kind : Decoded.Kind.values()) {
            batches.put(kind, new ArrayList<>());
        }
        bufferedRows = 0;
        writes = new EnumMap<>(Flush.class);
        for (Flush reason : Flush.values()) {
            var g = getRuntimeContext().getMetricGroup().addGroup("insert").addGroup("reason", reason.name());
            writes.put(reason, new Writes(g.counter("rows"), g.counter("calls"), g.counter("nanos"), g.counter("errors")));
        }
        conn = connect();
        conn.setAutoCommit(true);
        log.info("ClickHouse 연결 완료");
    }

    private Connection connect() throws SQLException {
        var properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("password", password);
        // 센서의 Float64 값이 VALUES 문자열을 거치며 반올림되지 않도록 이진 형식으로 보낸다.
        properties.setProperty("beta.row_binary_for_simple_insert", "true");
        // DriverManager에는 이전 배포의 클래스 로더가 등록한 드라이버가 남아 있을 수 있다.
        var connection = new com.clickhouse.jdbc.ClickHouseDriver().connect(url, properties);
        if (connection == null) throw new SQLException("지원하지 않는 ClickHouse JDBC URL");
        return connection;
    }

    @Override
    public void invoke(Decoded value, Context context) throws Exception {
        // 입력 시 한 번만 분류한다. 배치 크기와 대기 시간은 세 테이블이 공유한다.
        batches.get(value.kind()).add(value);
        bufferedRows++;
        if (bufferedRows >= batchSize) {
            flush(Flush.batch);
        } else if (bufferedRows == 1) {
            // 새 행이 도착해도 첫 행의 500ms 마감 시각을 미루지 않는다.
            flushDeadline = clock.getCurrentProcessingTime() + MAX_BATCH_WAIT_MS;
            flushTimer = clock.registerTimer(flushDeadline, timestamp -> {
                // 취소 전에 이미 연산자 큐에 들어간 타이머가 다음 배치를 비우지 않도록 한다.
                if (flushTimer != null && timestamp == flushDeadline) {
                    flush(Flush.timer);
                }
            });
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // 버퍼는 체크포인트에 포함되지 않는다. 쓰기 실패를 전파해야 미저장 행을 건너뛰지 않는다.
        flush(Flush.checkpoint);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // 복구 시 소스와 중복 제거 상태가 함께 되돌아가므로 이미 쓴 행도 다시 들어올 수 있다.
        // 조회용 FINAL 뷰가 (vehicle_id, boot_id, seq)가 같은 행을 하나로 합친다.
    }

    @Override
    public void close() throws Exception {
        try {
            flush(Flush.close);
        } finally {
            if (conn != null) {
                conn.close();
            }
        }
    }

    private void flush(Flush reason) throws SQLException {
        if (flushTimer != null) {
            flushTimer.cancel(false);
            flushTimer = null;
        }
        if (bufferedRows == 0) return;
        for (var batch : batches.entrySet()) {
            List<Decoded> rows = batch.getValue();
            if (rows.isEmpty()) continue;
            insert(batch.getKey(), rows, writes.get(reason));
            // 뒤 테이블에서 실패해도 close()에서 성공한 배치를 다시 쓰지 않는다.
            bufferedRows -= rows.size();
            rows.clear();
        }
    }

    private void insert(Decoded.Kind kind, List<Decoded> rows, Writes metrics) throws SQLException {
        ClickHouseInsert insert = ClickHouseInsert.forKind(kind);
        try (PreparedStatement statement = conn.prepareStatement(insert.sql())) {
            for (Decoded row : rows) {
                insert.bind(statement, row);
                statement.addBatch();
            }
            long start = System.nanoTime();
            try {
                statement.executeBatch();
            } catch (SQLException ex) {
                metrics.errors().inc();
                throw ex;
            }
            metrics.nanos().inc(System.nanoTime() - start);
            metrics.calls().inc();
            metrics.rows().inc(rows.size());
        }
    }
}
