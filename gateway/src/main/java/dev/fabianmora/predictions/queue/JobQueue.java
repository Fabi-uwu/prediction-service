package dev.fabianmora.predictions.queue;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Producer side of the reliable Redis queue. Workers move ids from {@code jobs}
 * to {@code processing:<worker>} and keep {@code heartbeat:<worker>} alive; key
 * names are shared with worker/predictor/jobqueue.py.
 */
@Component
public class JobQueue {
    public static final String JOBS = "jobs";
    public static final String DONE_CHANNEL = "prediction-done";
    static final String PROCESSING_PREFIX = "processing:";
    static final String HEARTBEAT_PREFIX = "heartbeat:";

    private final StringRedisTemplate redis;

    public JobQueue(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public void push(UUID id) {
        redis.opsForList().leftPush(JOBS, id.toString());
    }

    /**
     * Pushes only the ids that are not already waiting in the queue. Used by the
     * sweeper: re-pushing jobs that are merely slow (a long backlog) would
     * multiply the work exactly when the system is overloaded.
     */
    public int pushIfAbsent(List<UUID> ids) {
        List<Object> positions = redis.executePipelined((RedisCallback<Object>) conn -> {
            for (UUID id : ids) {
                conn.listCommands().lPos(JOBS.getBytes(), id.toString().getBytes());
            }
            return null;
        });
        int pushed = 0;
        for (int i = 0; i < ids.size(); i++) {
            if (isMissing(positions.get(i))) {
                push(ids.get(i));
                pushed++;
            }
        }
        return pushed;
    }

    private static boolean isMissing(Object lposResult) {
        return lposResult == null || (lposResult instanceof List<?> l && l.isEmpty());
    }

    /**
     * Moves every job held by a worker whose heartbeat expired back onto the main
     * queue. RPOPLPUSH is atomic per element, so concurrent gateways cannot
     * duplicate or drop a job. Returns how many jobs were re-queued.
     */
    public int requeueFromDeadWorkers() {
        int moved = 0;
        for (String processingKey : processingKeys()) {
            String worker = processingKey.substring(PROCESSING_PREFIX.length());
            if (Boolean.TRUE.equals(redis.hasKey(HEARTBEAT_PREFIX + worker))) {
                continue;
            }
            while (redis.opsForList().rightPopAndLeftPush(processingKey, JOBS) != null) {
                moved++;
            }
        }
        return moved;
    }

    private List<String> processingKeys() {
        List<String> keys = new ArrayList<>();
        ScanOptions options = ScanOptions.scanOptions().match(PROCESSING_PREFIX + "*").count(100).build();
        try (Cursor<String> cursor = redis.scan(options)) {
            cursor.forEachRemaining(keys::add);
        }
        return keys;
    }
}
