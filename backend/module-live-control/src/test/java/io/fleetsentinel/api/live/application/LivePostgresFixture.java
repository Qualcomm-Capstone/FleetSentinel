package io.fleetsentinel.api.live.application;

import com.zaxxer.hikari.HikariDataSource;
import io.fleetsentinel.api.live.model.PendingCommand;
import java.util.Map;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInstance;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

/** One disposable database per suite. Apply the same migrations as the API before creating any services. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class LivePostgresFixture {
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17.11-alpine");
    private final HikariDataSource pool = new HikariDataSource();
    final JdbcTemplate db = new JdbcTemplate(pool);
    final TransactionTemplate tx = new TransactionTemplate(new JdbcTransactionManager(pool));
    private final ObjectMapper json = new ObjectMapper();

    Map<String, Object> message(PendingCommand command) {
        return json.readValue(command.payload(), new TypeReference<>() {});
    }

    @BeforeAll
    void startPostgres() {
        postgres.start();
        pool.setJdbcUrl(postgres.getJdbcUrl());
        pool.setUsername(postgres.getUsername());
        pool.setPassword(postgres.getPassword());
        pool.setMaximumPoolSize(4);
        Flyway.configure().dataSource(pool).locations("classpath:db/migration").load().migrate();
    }

    @BeforeEach
    void clearLiveTables() {
        db.execute("TRUNCATE live_commands, live_viewers, live_channels, live_versions RESTART IDENTITY");
    }

    @AfterAll
    void stopPostgres() {
        pool.close();
        postgres.stop();
    }
}
