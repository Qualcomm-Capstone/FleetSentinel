package io.fleetsentinel.ingestion.config;

import java.nio.file.Path;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("ingestion")
public record IngestionProperties(String mqttUri, Path pki, String topic, int maxInflight) {}
