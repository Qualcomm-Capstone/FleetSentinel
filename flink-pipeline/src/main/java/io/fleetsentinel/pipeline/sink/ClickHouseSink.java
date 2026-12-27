package io.fleetsentinel.pipeline.sink;

import io.fleetsentinel.pipeline.model.Decoded;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ScheduledFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.Counter;

/** 작은 INSERT가 쌓이지 않도록 행을 모아 ClickHouse 테이블별로 한 번씩 쓴다. */
@Slf4j
public final class ClickHouseSink implements Sink<Decoded> {

    private static final long serialVersionUID = 1L;
    private static final long MAX_BATCH_WAIT_MS = 500;

    private final String url;
    private final String user;
    private final String password;
    private final int batchSize;

    public ClickHouseSink(String url, String user, String password, int batchSize) {
        if (batchSize <= 0) throw new IllegalArgumentException("batch-size는 0보다 커야 한다: " + batchSize);
        this.url = url;
        this.user = user;
        this.password = password;
        this.batchSize = batchSize;
    }

    @Override
    public SinkWriter<Decoded> createWriter(WriterInitContext context) throws IOException {
        try {
            return new Writer(context);
        } catch (SQLException e) {
            throw new IOException("ClickHouse 연결 실패", e);
        }
    }

    private Connection connect() throws SQLException {
        var properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("password", password);
        // 센서의 Float64 값이 VALUES 문자열을 거치며 반올림되지 않도록 이진 형식으로 보낸다.
        properties.setProperty("beta.row_binary_for_simple_insert", "true");
        // DriverManager에는 이전 배포의 클래스 로더가 등록한 드라이버가 남아 있을 수 있다.
        var connection = new com.clickhouse.jdbc.Driver().connect(url, properties);
        if (connection == null) throw new SQLException("지원하지 않는 ClickHouse JDBC URL");
        return connection;
    }

    private enum FlushReason { batch, timer, checkpoint, close }
    private record WriteMetrics(Counter rows, Counter calls, Counter nanos, Counter errors) {}

    private final class Writer implements SinkWriter<Decoded> {
        private final Connection conn;
        private final ProcessingTimeService clock;
        private final EnumMap<Decoded.Kind, List<Decoded>> batches = new EnumMap<>(Decoded.Kind.class);
        private final EnumMap<FlushReason, WriteMetrics> metrics = new EnumMap<>(FlushReason.class);
        private int bufferedRows;
        private ScheduledFuture<?> flushTimer;
        private long flushDeadline;

        private Writer(WriterInitContext context) throws SQLException {
            clock = context.getProcessingTimeService();
            for (Decoded.Kind kind : Decoded.Kind.values()) {
                batches.put(kind, new ArrayList<>());
            }
            var insert = context.metricGroup().addGroup("insert");
            for (FlushReason reason : FlushReason.values()) {
                var group = insert.addGroup("reason", reason.name());
                metrics.put(reason, new WriteMetrics(group.counter("rows"), group.counter("calls"),
                        group.counter("nanos"), group.counter("errors")));
            }
            conn = connect();
            log.info("ClickHouse 연결 완료");
        }

        @Override
        public void write(Decoded value, Context context) throws IOException {
            // 입력 시 한 번만 분류한다. 배치 크기와 대기 시간은 세 테이블이 공유한다.
            batches.get(value.kind()).add(value);
            bufferedRows++;
            if (bufferedRows >= batchSize) {
                flushBatch(FlushReason.batch);
            } else if (bufferedRows == 1) {
                // 새 행이 도착해도 첫 행의 500ms 마감 시각을 미루지 않는다.
                flushDeadline = clock.getCurrentProcessingTime() + MAX_BATCH_WAIT_MS;
                flushTimer = clock.registerTimer(flushDeadline, timestamp -> {
                    // 취소 전에 이미 큐에 들어간 타이머가 다음 배치를 비우지 않도록 한다.
                    if (flushTimer != null && timestamp == flushDeadline) {
                        flushBatch(FlushReason.timer);
                    }
                });
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            // 버퍼는 체크포인트에 포함되지 않는다. 쓰기 실패를 전파해야 미저장 행을 건너뛰지 않는다.
            flushBatch(endOfInput ? FlushReason.close : FlushReason.checkpoint);
        }

        @Override
        public void close() throws Exception {
            // 입력 종료 신호 없이 작업이 닫혀도 남은 행을 저장한다.
            try (conn) {
                flushBatch(FlushReason.close);
            }
        }

        private void flushBatch(FlushReason reason) throws IOException {
            if (flushTimer != null) {
                flushTimer.cancel(false);
                flushTimer = null;
            }
            if (bufferedRows == 0) return;
            for (var batch : batches.entrySet()) {
                List<Decoded> rows = batch.getValue();
                if (rows.isEmpty()) continue;
                insert(batch.getKey(), rows, metrics.get(reason));
                // 뒤 테이블에서 실패해도 close()에서 성공한 배치를 다시 쓰지 않는다.
                bufferedRows -= rows.size();
                rows.clear();
            }
        }

        private void insert(Decoded.Kind kind, List<Decoded> rows, WriteMetrics writes) throws IOException {
            ClickHouseInsert insert = ClickHouseInsert.forKind(kind);
            try (PreparedStatement statement = conn.prepareStatement(insert.sql())) {
                for (Decoded row : rows) {
                    insert.bind(statement, row);
                    statement.addBatch();
                }
                long start = System.nanoTime();
                try {
                    statement.executeBatch();
                } catch (SQLException e) {
                    writes.errors().inc();
                    throw e;
                }
                writes.nanos().inc(System.nanoTime() - start);
                writes.calls().inc();
                writes.rows().inc(rows.size());
            } catch (SQLException e) {
                throw new IOException("ClickHouse 배치 저장 실패 (" + kind + ")", e);
            }
        }
    }
}
