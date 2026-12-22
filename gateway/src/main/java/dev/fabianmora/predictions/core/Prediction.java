package dev.fabianmora.predictions.core;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/** One prediction job as stored in PostgreSQL. */
public record Prediction(
        UUID id,
        Status status,
        Map<String, Object> features,
        Map<String, Object> result,
        String error,
        int attempts,
        Instant createdAt,
        Instant completedAt) {

    public enum Status {
        QUEUED, RUNNING, DONE, FAILED;

        public boolean isFinal() {
            return this == DONE || this == FAILED;
        }
    }
}
