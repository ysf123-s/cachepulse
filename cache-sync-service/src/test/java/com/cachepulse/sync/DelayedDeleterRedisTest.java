package com.cachepulse.sync;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** 延迟双删的队列在真实 Redis 上：到点才删，实例换了也照删，几个实例一起取时每个键只删一次。只用 DB 15 和随机 key。 */
@EnabledIfSystemProperty(named = "cache.test.redis.host", matches = ".+")
class DelayedDeleterRedisTest {
    private final AtomicLong now = new AtomicLong(1_000_000);
    private final String prefix = "test-delete-again:" + UUID.randomUUID() + ":";
    private final String queue = "cachepulse:test-delete-again:" + UUID.randomUUID();
    private final List<DelayedDeleter> deleters = new ArrayList<>();
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;

    @BeforeEach
    void setUp() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(System.getProperty("cache.test.redis.host"),
                Integer.parseInt(System.getenv().getOrDefault("CACHE_TEST_REDIS_PORT", "6379")));
        config.setDatabase(15);
        config.setPassword(RedisPassword.of(System.getenv().getOrDefault("CACHE_TEST_REDIS_PASSWORD", "")));
        factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();
        factory.start();
        redis = new StringRedisTemplate(factory);
    }

    @AfterEach
    void tearDown() {
        deleters.forEach(DelayedDeleter::destroy);
        redis.delete(queue);
        var keys = redis.keys(prefix + "*");
        if (keys != null && !keys.isEmpty()) {
            redis.delete(keys);
        }
        factory.destroy();
    }

    @Test
    void deletesWrittenBackValueOnlyAfterTheDelay() {
        DelayedDeleter deleter = deleter();
        deleter.schedule(List.of(prefix + "7"));
        redis.opsForValue().set(prefix + "7", "old");

        now.addAndGet(999);
        deleter.runDue();
        assertThat(redis.hasKey(prefix + "7")).isTrue();

        now.addAndGet(1);
        deleter.runDue();
        assertThat(redis.hasKey(prefix + "7")).isFalse();
        assertThat(deleter.pendingKeys()).isZero();
    }

    @Test
    void anotherInstanceRunsTheSecondDeleteAfterTheFirstStopped() {
        DelayedDeleter first = deleter();
        first.schedule(List.of(prefix + "7"));
        first.destroy();
        redis.opsForValue().set(prefix + "7", "old");

        now.addAndGet(1_000);
        deleter().runDue();

        assertThat(redis.hasKey(prefix + "7")).isFalse();
    }

    @Test
    void rescheduledKeyWaitsForTheLaterChange() {
        DelayedDeleter deleter = deleter();
        deleter.schedule(List.of(prefix + "7"));
        now.addAndGet(600);
        deleter.schedule(List.of(prefix + "7"));
        redis.opsForValue().set(prefix + "7", "old");

        now.addAndGet(400);
        deleter.runDue();
        assertThat(redis.hasKey(prefix + "7")).isTrue();

        now.addAndGet(600);
        deleter.runDue();
        assertThat(redis.hasKey(prefix + "7")).isFalse();
    }

    @Test
    void instancesClaimingTogetherDeleteEachKeyOnce() throws Exception {
        List<String> keys = IntStream.range(0, 2_000).mapToObj(i -> prefix + i).toList();
        DelayedDeleter scheduler = deleter();
        for (int from = 0; from < keys.size(); from += 200) {
            scheduler.schedule(keys.subList(from, from + 200));
        }
        keys.forEach(key -> redis.opsForValue().set(key, "old"));
        now.addAndGet(1_000);

        List<SimpleMeterRegistry> metrics = List.of(new SimpleMeterRegistry(), new SimpleMeterRegistry(),
                new SimpleMeterRegistry());
        List<DelayedDeleter> instances = metrics.stream().map(this::deleter).toList();
        ExecutorService pool = Executors.newFixedThreadPool(instances.size());
        CountDownLatch start = new CountDownLatch(1);
        for (DelayedDeleter instance : instances) {
            pool.submit(() -> {
                start.await();
                instance.runDue();
                return null;
            });
        }
        start.countDown();
        pool.shutdown();
        assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();

        double deleted = metrics.stream().mapToDouble(m -> m.get("canal.cache.delete_again.deleted").counter().count()).sum();
        assertThat(deleted).isEqualTo(keys.size());
        assertThat(redis.opsForZSet().zCard(queue)).isZero();
        assertThat(redis.countExistingKeys(keys)).isZero();
    }

    private DelayedDeleter deleter() {
        return deleter(new SimpleMeterRegistry());
    }

    private DelayedDeleter deleter(SimpleMeterRegistry metrics) {
        DelayedDeleter deleter = new DelayedDeleter(redis, metrics, 1_000, 3_600_000, queue, now::get);
        deleters.add(deleter);
        return deleter;
    }
}
