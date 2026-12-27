package io.fleetsentinel.api.clip.config;

import io.fleetsentinel.api.clip.model.ClipJob;
import jakarta.persistence.EntityManagerFactory;
import java.util.Map;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.orm.jpa.LocalContainerEntityManagerFactoryBean;
import org.springframework.orm.jpa.vendor.HibernateJpaVendorAdapter;
import org.springframework.transaction.annotation.EnableTransactionManagement;

/** Map the clip entities and outbox to the shared PostgreSQL database. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "fleetsentinel.clips.enabled", havingValue = "true")
@EnableTransactionManagement
@EnableConfigurationProperties({ClipProperties.class, ClipMqttProperties.class})
class ClipConfiguration {
    @Bean
    @DependsOn("postgresMigrations")
    LocalContainerEntityManagerFactoryBean clipEntityManagerFactory(
            @Qualifier("postgresDataSource") DataSource database) {
        var factory = new LocalContainerEntityManagerFactoryBean();
        factory.setPersistenceUnitName("clips");
        factory.setDataSource(database);
        factory.setPackagesToScan(ClipJob.class.getPackageName());
        factory.setJpaVendorAdapter(new HibernateJpaVendorAdapter());
        factory.setJpaPropertyMap(Map.of("hibernate.hbm2ddl.auto", "validate"));
        return factory;
    }

    @Bean(defaultCandidate = false)
    JpaTransactionManager clipTransactionManager(@Qualifier("clipEntityManagerFactory") EntityManagerFactory factory) {
        return new JpaTransactionManager(factory);
    }
}
