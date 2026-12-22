package dev.fabianmora.predictions.queue;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.core.task.SyncTaskExecutor;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Lets HTTP requests wait for a result without polling the database: workers
 * publish finished job ids on a Redis channel and this completes the matching
 * future. A missed message only costs the waiter its timeout, after which it
 * reads the database anyway.
 */
@Component
public class CompletionNotifier implements MessageListener, DisposableBean {
    private final ConcurrentMap<UUID, CompletableFuture<Void>> waiters = new ConcurrentHashMap<>();
    private final RedisMessageListenerContainer container;

    public CompletionNotifier(RedisConnectionFactory factory) {
        container = new RedisMessageListenerContainer();
        container.setConnectionFactory(factory);
        // onMessage only completes a future: run it on the subscription thread
        // instead of the default executor, which starts a new thread per message.
        container.setTaskExecutor(new SyncTaskExecutor());
        container.addMessageListener(this, new ChannelTopic(JobQueue.DONE_CHANNEL));
        container.afterPropertiesSet();
        container.start();
    }

    /** Register before the job is enqueued so a fast completion cannot be missed. */
    public CompletableFuture<Void> register(UUID id) {
        return waiters.computeIfAbsent(id, k -> new CompletableFuture<>());
    }

    public void unregister(UUID id) {
        waiters.remove(id);
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        try {
            CompletableFuture<Void> f = waiters.remove(UUID.fromString(new String(message.getBody())));
            if (f != null) {
                f.complete(null);
            }
        } catch (IllegalArgumentException ignored) {
            // not a job id: some other publisher on the channel
        }
    }

    @Override
    public void destroy() throws Exception {
        container.destroy();
    }
}
