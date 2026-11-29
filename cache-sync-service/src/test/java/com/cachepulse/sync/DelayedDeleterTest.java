package com.cachepulse.sync;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 延迟双删（docs/design/zero-intrusion.md 第 4 节）：只是兜底，丢了、失败了都不影响 Kafka 位点。真实 Redis 见 DelayedDeleterRedisTest。 */
class DelayedDeleterTest {
    private final RedisTemplate<String, String> redis = mock(RedisTemplate.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final AtomicLong now = new AtomicLong(1_000_000);
    private DelayedDeleter deleter;

    @AfterEach
    void tearDown() {
        if (deleter != null) {
            deleter.destroy();
        }
    }

    @Test
    void queuesTheKeysOnceWithTheirDueTime() {
        deleter = deleter(1_000);
        when(redis.execute(eq(DelayedDeleter.SCHEDULE), anyList(), any(Object[].class))).thenReturn(2L);

        deleter.schedule(List.of("inventory::7", "inventory::8", "inventory::7"));

        verify(redis).execute(eq(DelayedDeleter.SCHEDULE), eq(List.of("q")),
                eq("1001000"), eq(String.valueOf(DelayedDeleter.MAX_PENDING_KEYS)), eq("inventory::7"), eq("inventory::8"));
        assertThat(count("canal.cache.delete_again.scheduled")).isEqualTo(2);
    }

    @Test
    void zeroDelayTurnsItOff() {
        deleter = deleter(0);

        deleter.schedule(List.of("inventory::7"));

        verifyNoInteractions(redis);
        assertThat(deleter.delayMs()).isZero();
    }

    @Test
    void fullQueueDropsAndCounts() {
        deleter = deleter(1_000);
        when(redis.execute(eq(DelayedDeleter.SCHEDULE), anyList(), any(Object[].class))).thenReturn(-1L);

        deleter.schedule(List.of("inventory::7"));

        assertThat(count("canal.cache.delete_again.dropped")).isEqualTo(1);
        assertThat(count("canal.cache.delete_again.scheduled")).isZero();
    }

    @Test
    void redisErrorsAreCountedAndNeverThrown() {
        deleter = deleter(1_000);
        when(redis.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenThrow(new RedisConnectionFailureException("Redis unavailable"));

        deleter.schedule(List.of("inventory::7"));
        deleter.runDue();

        assertThat(count("canal.cache.delete_again.failed")).isEqualTo(2);
    }

    @Test
    void countsKeysThatWereWrittenBackAndStopsWhenFewerThanABatchAreDue() {
        deleter = deleter(1_000);
        when(redis.execute(eq(DelayedDeleter.CLAIM), anyList(), any(Object[].class))).thenReturn(List.of(3L, 1L));

        deleter.runDue();

        verify(redis, times(1)).execute(eq(DelayedDeleter.CLAIM), eq(List.of("q")), eq("1000000"),
                eq(String.valueOf(DelayedDeleter.CLAIM_BATCH)));
        assertThat(count("canal.cache.delete_again.deleted")).isEqualTo(1);
    }

    private DelayedDeleter deleter(long delayMs) {
        // 轮询间隔设得很长，测试里手动调用 runDue
        return new DelayedDeleter(redis, metrics, delayMs, 3_600_000, "q", now::get);
    }

    private double count(String name) {
        return metrics.get(name).counter().count();
    }
}
