package io.fleetsentinel.api.clip.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Validated
@ConfigurationProperties("fleetsentinel.clips")
public class ClipProperties {
    private boolean enabled;
    @NotBlank private String topic = "telemetry.records";
    private boolean workerEnabled = true;
    @Min(10) private int workerPollIntervalMs = 500;
    @Min(60) private int leaseSeconds = 180;
}
