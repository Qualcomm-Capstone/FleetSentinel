package io.fleetsentinel.ingestion;

import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class IngestionApplication {
    public static void main(String[] args) {
        SpringApplication.run(IngestionApplication.class, args);
    }

    @Bean(destroyMethod = "close")
    SdkTracerProvider traces(@Value("${OTEL_EXPORTER_OTLP_ENDPOINT:}") String endpoint) {
        var builder = SdkTracerProvider.builder().setSampler(Sampler.alwaysOff());
        if (!endpoint.isBlank()) {
            var exporter = OtlpHttpSpanExporter.builder()
                    .setEndpoint(endpoint.replaceFirst("/+$", "") + "/v1/traces")
                    .setTimeout(Duration.ofSeconds(3)).build();
            builder.setResource(Resource.builder().put("service.name", "mqtt-bridge").build())
                    .setSampler(Sampler.traceIdRatioBased(0.1))
                    .addSpanProcessor(BatchSpanProcessor.builder(exporter).build());
        }
        return builder.build();
    }
}
