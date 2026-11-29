package com.cachepulse.sync;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** 心跳写入锁在真实 Redis 上：同一时间只有一个写入者，持有者停了别人接手，过期后不会删掉别人的锁。 */
@EnabledIfSystemProperty(named = "cache.test.redis.host", matches = ".+")
class HeartbeatWriterLockRedisTest {
    private final String key = "cachepulse:test-heartbeat-writer:" + UUID.randomUUID();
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
        redis.delete(key);
        factory.destroy();
    }

    @Test
    void onlyOneWriterAndReleaseHandsOverAtOnce() {
        HeartbeatWriterLock a = new HeartbeatWriterLock(redis, key, "a", 10_000);
        HeartbeatWriterLock b = new HeartbeatWriterLock(redis, key, "b", 10_000);

        assertThat(a.tryAcquire()).isTrue();
        assertThat(b.tryAcquire()).isFalse();
        assertThat(a.tryAcquire()).isTrue();

        a.release();
        assertThat(b.tryAcquire()).isTrue();
        assertThat(redis.opsForValue().get(key)).isEqualTo("b");
    }

    @Test
    void stoppedWriterExpiresAndItsLateReleaseKeepsTheNewOwner() {
        HeartbeatWriterLock a = new HeartbeatWriterLock(redis, key, "a", 200);
        HeartbeatWriterLock b = new HeartbeatWriterLock(redis, key, "b", 10_000);
        assertThat(a.tryAcquire()).isTrue();

        await().atMost(java.time.Duration.ofSeconds(3)).until(b::tryAcquire);
        a.release();

        assertThat(redis.opsForValue().get(key)).isEqualTo("b");
    }
}
