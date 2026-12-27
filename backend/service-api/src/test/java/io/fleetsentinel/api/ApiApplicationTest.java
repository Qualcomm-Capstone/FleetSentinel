package io.fleetsentinel.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.fleetsentinel.api.clip.application.ClipWorker;
import io.fleetsentinel.api.live.signaling.ExchangeController;
import io.fleetsentinel.api.telemetry.application.TelemetryQueryService;
import io.fleetsentinel.api.telemetry.web.ApiExceptionHandler;
import io.fleetsentinel.api.telemetry.web.OperationsController;
import io.fleetsentinel.api.telemetry.web.QueryController;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.web.method.ControllerAdviceBean;

@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false",
        "fleetsentinel.live.enabled=false", "fleetsentinel.live.direct=true", "fleetsentinel.clips.enabled=false"})
class ApiApplicationTest {
    @Test void queriesStartWithoutClipStorageOrOperatorCertificates(@Autowired ApplicationContext context) {
        assertThat(context.getBean(TelemetryQueryService.class)).isNotNull();
        assertThat(context.getBeansOfType(DataSource.class)).containsOnlyKeys("dataSource");
        assertThat(context.getBeansOfType(ClipWorker.class)).isEmpty();
        assertThat(context.getBeansOfType(ExchangeController.class)).isEmpty();
        assertThat(context.containsBean("liveControl")).isFalse();
    }

    @Test void telemetryErrorsStayWithQueryControllers(@Autowired ApplicationContext context) {
        assertThat(ControllerAdviceBean.findAnnotatedBeans(context))
                .filteredOn(advice -> advice.getBeanType() == ApiExceptionHandler.class)
                .singleElement().satisfies(advice -> {
                    assertThat(advice.isApplicableToBeanType(QueryController.class)).isTrue();
                    assertThat(advice.isApplicableToBeanType(OperationsController.class)).isTrue();
                    assertThat(advice.isApplicableToBeanType(ExchangeController.class)).isFalse();
                });
    }

    @ParameterizedTest
    @CsvSource({"broker,,broker,broker", ",legacy,legacy,legacy", "broker,legacy,broker,legacy"})
    void sharesBrokerUnlessBothAddressesAreConfigured(String common, String legacy, String live, String clips) {
        var config = new ApplicationContextRunner().withInitializer(new ConfigDataApplicationContextInitializer());
        if (common != null) config = config.withPropertyValues("MQTT_URI=ssl://" + common);
        if (legacy != null) config = config.withPropertyValues("CLIP_MQTT_URI=ssl://" + legacy);
        config.run(context -> {
            var settings = context.getEnvironment();
            assertThat(settings.getProperty("fleetsentinel.live.mqtt-uri")).isEqualTo("ssl://" + live);
            assertThat(settings.getProperty("fleetsentinel.clips.mqtt.uri")).isEqualTo("ssl://" + clips);
        });
    }
}
