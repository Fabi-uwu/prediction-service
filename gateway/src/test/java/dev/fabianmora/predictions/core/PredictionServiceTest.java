package dev.fabianmora.predictions.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.fabianmora.predictions.queue.CompletionNotifier;
import dev.fabianmora.predictions.queue.JobQueue;
import dev.fabianmora.predictions.store.PredictionRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class PredictionServiceTest {
    private static final Map<String, Object> FEATURES = Map.of("hour", 9, "weather", "clear");

    @Mock
    private PredictionRepository repository;

    @Mock
    private JobQueue queue;

    @Mock
    private CompletionNotifier notifier;

    private PredictionService service;

    @BeforeEach
    void setUp() {
        service = new PredictionService(repository, queue, notifier, new PredictionsProperties(5000, 15000, 2000));
    }

    private static Prediction stored(UUID id, Prediction.Status status, Map<String, Object> features) {
        return new Prediction(id, status, features, null, null, 0, Instant.now(), null);
    }

    @Test
    void submit_insertsRowBeforeEnqueueing() {
        when(repository.insert(any(), eq(null), eq(FEATURES))).thenReturn(true);

        var sub = service.submit(FEATURES, null, Duration.ZERO);

        ArgumentCaptor<UUID> inserted = ArgumentCaptor.forClass(UUID.class);
        verify(repository).insert(inserted.capture(), eq(null), eq(FEATURES));
        verify(queue).push(inserted.getValue());
        assertThat(sub.created()).isTrue();
        assertThat(sub.prediction().id()).isEqualTo(inserted.getValue());
    }

    @Test
    void submit_sameKeySameBody_returnsExistingWithoutEnqueueing() {
        Prediction existing = stored(UUID.randomUUID(), Prediction.Status.DONE, FEATURES);
        when(repository.insert(any(), eq("k1"), any())).thenReturn(false);
        when(repository.findByIdempotencyKey("k1")).thenReturn(Optional.of(existing));

        var sub = service.submit(FEATURES, "k1", Duration.ZERO);

        assertThat(sub.created()).isFalse();
        assertThat(sub.prediction()).isEqualTo(existing);
        verify(queue, never()).push(any());
    }

    @Test
    void submit_sameKeyDifferentBody_isAConflict() {
        when(repository.insert(any(), eq("k1"), any())).thenReturn(false);
        when(repository.findByIdempotencyKey("k1"))
                .thenReturn(Optional.of(stored(UUID.randomUUID(), Prediction.Status.QUEUED, Map.of("hour", 23))));

        assertThatThrownBy(() -> service.submit(FEATURES, "k1", Duration.ZERO))
                .isInstanceOf(IdempotencyConflictException.class)
                .hasMessageContaining("k1");
    }

    @Test
    void submit_whenRedisIsDown_stillReturnsTheQueuedJob() {
        when(repository.insert(any(), any(), any())).thenReturn(true);
        doThrow(new IllegalStateException("redis down")).when(queue).push(any());

        var sub = service.submit(FEATURES, null, Duration.ZERO);

        // The row exists, so the sweeper will push it once Redis is back.
        assertThat(sub.prediction().status()).isEqualTo(Prediction.Status.QUEUED);
    }

    @Test
    void submit_withWait_registersBeforeEnqueueingAndReturnsFinishedJob() {
        when(repository.insert(any(), any(), any())).thenReturn(true);
        when(notifier.register(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(repository.findById(any())).thenAnswer(
                inv -> Optional.of(stored(inv.getArgument(0), Prediction.Status.DONE, FEATURES)));

        var sub = service.submit(FEATURES, null, Duration.ofSeconds(1));

        var order = org.mockito.Mockito.inOrder(notifier, queue);
        order.verify(notifier).register(any());
        order.verify(queue).push(any());
        assertThat(sub.prediction().status()).isEqualTo(Prediction.Status.DONE);
    }

    @Test
    void getAndWait_timesOutAndReturnsCurrentState() {
        UUID id = UUID.randomUUID();
        when(repository.findById(id)).thenReturn(Optional.of(stored(id, Prediction.Status.RUNNING, FEATURES)));
        when(notifier.register(id)).thenReturn(new CompletableFuture<>());

        var result = service.getAndWait(id, Duration.ofMillis(50));

        assertThat(result).get().extracting(Prediction::status).isEqualTo(Prediction.Status.RUNNING);
        verify(notifier).unregister(id);
    }

    @Test
    void getAndWait_finishedJob_returnsImmediately() {
        UUID id = UUID.randomUUID();
        when(repository.findById(id)).thenReturn(Optional.of(stored(id, Prediction.Status.DONE, FEATURES)));

        service.getAndWait(id, Duration.ofSeconds(5));

        verify(notifier, never()).register(any());
    }

    @Test
    void clampWait_boundsTheRequestedWait() {
        assertThat(service.clampWait(-5)).isEqualTo(Duration.ZERO);
        assertThat(service.clampWait(1200)).isEqualTo(Duration.ofMillis(1200));
        assertThat(service.clampWait(999_999)).isEqualTo(Duration.ofMillis(5000));
    }

    @Test
    void properties_rejectNonPositiveDurations() {
        assertThatThrownBy(() -> new PredictionsProperties(1000, 0, 2000))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
