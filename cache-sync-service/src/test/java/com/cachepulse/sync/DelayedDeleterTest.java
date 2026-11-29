package com.cachepulse.sync;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisTemplate;

import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.*;

/** 延迟双删（docs/design/zero-intrusion.md 第 4 节）：只是兜底，丢了、失败了都不影响 Kafka 位点。 */
class DelayedDeleterTest {
    private final RedisTemplate<String, String> redis = mock(RedisTemplate.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private DelayedDeleter deleter;

    @AfterEach
    void tearDown() {
        if (deleter != null) {
            deleter.destroy();
        }
    }

    @Test
    void deletesTheSameKeysAgainAfterTheDelay() {
        deleter = new DelayedDeleter(redis, metrics, 50);
        when(redis.delete(anyCollection())).thenReturn(1L);

        deleter.schedule(List.of("inventory::7", "inventory::8"));

        verify(redis, timeout(2_000)).delete(List.of("inventory::7", "inventory::8"));
        waitUntilNothingPending();
        assertThat(count("canal.cache.delete_again.scheduled")).isEqualTo(2);
        assertThat(count("canal.cache.delete_again.deleted")).isEqualTo(1);
    }

    @Test
    void zeroDelayTurnsItOff() {
        deleter = new DelayedDeleter(redis, metrics, 0);

        deleter.schedule(List.of("inventory::7"));

        verifyNoInteractions(redis);
        assertThat(deleter.delayMs()).isZero();
    }

    @Test
    void tooManyPendingKeysAreDroppedAndCounted() {
        deleter = new DelayedDeleter(redis, metrics, 60_000);
        List<String> keys = IntStream.rangeClosed(0, DelayedDeleter.MAX_PENDING_KEYS).mapToObj(i -> "k:" + i).toList();

        deleter.schedule(keys);

        assertThat(count("canal.cache.delete_again.dropped")).isEqualTo(keys.size());
        assertThat(deleter.pendingKeys()).isZero();
        verifyNoInteractions(redis);
    }

    @Test
    void failedSecondDeleteIsCountedAndReleasesItsPendingSlots() {
        deleter = new DelayedDeleter(redis, metrics, 20);
        when(redis.delete(anyCollection())).thenThrow(new RedisConnectionFailureException("Redis unavailable"));

        deleter.schedule(List.of("inventory::7"));

        verify(redis, timeout(2_000)).delete(List.of("inventory::7"));
        waitUntilNothingPending();
        assertThat(count("canal.cache.delete_again.failed")).isEqualTo(1);
    }

    @Test
    void afterShutdownNothingIsScheduled() {
        deleter = new DelayedDeleter(redis, metrics, 20);
        deleter.destroy();

        deleter.schedule(List.of("inventory::7"));

        assertThat(count("canal.cache.delete_again.dropped")).isEqualTo(1);
        assertThat(deleter.pendingKeys()).isZero();
    }

    private void waitUntilNothingPending() {
        await().atMost(Duration.ofSeconds(2)).until(() -> deleter.pendingKeys() == 0);
    }

    private double count(String name) {
        return metrics.get(name).counter().count();
    }
}
