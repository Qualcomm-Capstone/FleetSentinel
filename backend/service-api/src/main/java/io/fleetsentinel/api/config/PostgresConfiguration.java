package io.fleetsentinel.api.config;

import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.jdbc.health.DataSourceHealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** One transactional database for live control and uploads. ClickHouse remains the default query pool. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnExpression("${fleetsentinel.live.enabled:false} or ${fleetsentinel.clips.enabled:false}")
class PostgresConfiguration {
    @Bean(defaultCandidate = false)
    @ConfigurationProperties("fleetsentinel.postgres")
    DataSourceProperties postgresProperties() {
        return new DataSourceProperties();
    }

    @Bean(defaultCandidate = false, destroyMethod = "close")
    @ConfigurationProperties("fleetsentinel.postgres.hikari")
    HikariDataSource postgresDataSource(@Qualifier("postgresProperties") DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder().type(HikariDataSource.class).build();
    }

    @Bean(initMethod = "migrate")
    Flyway postgresMigrations(@Qualifier("postgresDataSource") HikariDataSource database) {
        return Flyway.configure().dataSource(database).locations("classpath:db/migration").load();
    }

    @Bean
    DataSourceHealthIndicator postgresHealthIndicator(@Qualifier("postgresDataSource") HikariDataSource database) {
        return new DataSourceHealthIndicator(database, "SELECT 1");
    }
}
