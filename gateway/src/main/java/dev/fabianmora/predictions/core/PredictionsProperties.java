package dev.fabianmora.predictions.core;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "predictions")
public record PredictionsProperties(long maxWaitMs, long staleQueuedAfterMs, long maintenanceIntervalMs) {
    public PredictionsProperties {
        if (maxWaitMs < 0 || staleQueuedAfterMs <= 0 || maintenanceIntervalMs <= 0) {
            throw new IllegalArgumentException("predictions.* durations must be positive");
        }
    }
}
