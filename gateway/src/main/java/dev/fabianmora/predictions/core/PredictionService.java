package dev.fabianmora.predictions.core;

import dev.fabianmora.predictions.queue.CompletionNotifier;
import dev.fabianmora.predictions.queue.JobQueue;
import dev.fabianmora.predictions.store.PredictionRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class PredictionService {
    private static final Logger log = LoggerFactory.getLogger(PredictionService.class);

    private final PredictionRepository repository;
    private final JobQueue queue;
    private final CompletionNotifier notifier;
    private final PredictionsProperties props;

    public PredictionService(
            PredictionRepository repository, JobQueue queue, CompletionNotifier notifier, PredictionsProperties props) {
        this.repository = repository;
        this.queue = queue;
        this.notifier = notifier;
        this.props = props;
    }

    /** Outcome of a submission: the job, and whether this call created it. */
    public record Submission(Prediction prediction, boolean created) {}

    /**
     * Stores the job, then enqueues it. The row is written first so a job can
     * never be processed without a record; if the Redis push fails, the row
     * stays QUEUED and the sweeper in {@link QueueMaintenance} pushes it again.
     */
    public Submission submit(Map<String, Object> features, String idempotencyKey, Duration wait) {
        UUID id = UUID.randomUUID();
        if (!repository.insert(id, idempotencyKey, features)) {
            Prediction existing = repository.findByIdempotencyKey(idempotencyKey)
                    .orElseThrow(() -> new IllegalStateException("idempotency key vanished: " + idempotencyKey));
            if (!existing.features().equals(features)) {
                throw new IdempotencyConflictException(idempotencyKey);
            }
            return new Submission(existing, false);
        }

        CompletableFuture<Void> done = wait.isZero() ? null : notifier.register(id);
        try {
            queue.push(id);
        } catch (RuntimeException e) {
            log.warn("enqueue failed for {}, the sweeper will retry: {}", id, e.toString());
        }
        if (done == null) {
            // Just inserted, nothing else can have changed it yet: skip the read-back.
            return new Submission(new Prediction(id, Prediction.Status.QUEUED, features, null, null, 0, Instant.now(), null), true);
        }
        awaitQuietly(id, done, wait);
        return new Submission(get(id).orElseThrow(), true);
    }

    public Optional<Prediction> get(UUID id) {
        return repository.findById(id);
    }

    /** Long-poll: returns once the job is final or the wait elapses. */
    public Optional<Prediction> getAndWait(UUID id, Duration wait) {
        Optional<Prediction> current = repository.findById(id);
        if (current.isEmpty() || current.get().status().isFinal() || wait.isZero()) {
            return current;
        }
        CompletableFuture<Void> done = notifier.register(id);
        // Re-read after registering, in case it finished in between.
        Optional<Prediction> again = repository.findById(id);
        if (again.isPresent() && again.get().status().isFinal()) {
            notifier.unregister(id);
            return again;
        }
        awaitQuietly(id, done, wait);
        return repository.findById(id);
    }

    public Duration clampWait(long requestedMs) {
        return Duration.ofMillis(Math.max(0, Math.min(requestedMs, props.maxWaitMs())));
    }

    private void awaitQuietly(UUID id, CompletableFuture<Void> done, Duration wait) {
        try {
            done.get(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            notifier.unregister(id);  // caller gets the current (non-final) state
        } catch (InterruptedException e) {
            notifier.unregister(id);
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            notifier.unregister(id);
            throw new IllegalStateException(e.getCause());
        }
    }
}
