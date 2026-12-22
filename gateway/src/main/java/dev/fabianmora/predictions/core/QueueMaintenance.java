package dev.fabianmora.predictions.core;

import dev.fabianmora.predictions.queue.JobQueue;
import dev.fabianmora.predictions.store.PredictionRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Self-healing for the two ways a job could get stuck:
 * <ul>
 *   <li>a worker crashed while holding jobs: its heartbeat expires and its
 *       processing list is moved back to the queue;</li>
 *   <li>the Redis push was lost (Redis down or restarted without persistence):
 *       rows left QUEUED for too long are pushed again.</li>
 * </ul>
 * Both can produce a duplicate delivery; workers treat finished jobs as no-ops.
 * Safe to run on several gateway instances at once.
 */
@Component
public class QueueMaintenance {
    private static final Logger log = LoggerFactory.getLogger(QueueMaintenance.class);
    private static final int SWEEP_BATCH = 500;

    private final JobQueue queue;
    private final PredictionRepository repository;
    private final PredictionsProperties props;

    public QueueMaintenance(JobQueue queue, PredictionRepository repository, PredictionsProperties props) {
        this.queue = queue;
        this.repository = repository;
        this.props = props;
    }

    @Scheduled(fixedDelayString = "${predictions.maintenance-interval-ms}",
            initialDelayString = "${predictions.maintenance-interval-ms}")
    public void run() {
        try {
            int requeued = queue.requeueFromDeadWorkers();
            if (requeued > 0) {
                log.warn("re-queued {} jobs from workers with expired heartbeats", requeued);
            }
            List<UUID> stale = repository.claimStaleQueued(
                    Instant.now().minusMillis(props.staleQueuedAfterMs()), SWEEP_BATCH);
            int pushed = stale.isEmpty() ? 0 : queue.pushIfAbsent(stale);
            if (pushed > 0) {
                log.warn("re-pushed {} jobs that were QUEUED but missing from Redis", pushed);
            }
        } catch (RuntimeException e) {
            // Keep the schedule alive; the next run retries.
            log.error("queue maintenance failed", e);
        }
    }
}
