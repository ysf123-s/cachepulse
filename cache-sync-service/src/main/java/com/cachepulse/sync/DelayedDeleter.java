package com.cachepulse.sync;

import com.cachepulse.cache.core.CacheKeys;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * 延迟双删：零入侵规则的键删完以后，隔 {@code cachepulse.delete-again-ms} 再删一次（docs/design/zero-intrusion.md）。
 * 挡住"改库前查到旧值、删完以后才写回"的大部分情况；比这更晚的写回挡不住，要防住得接 Starter 用令牌。
 *
 * <p>待删的键放在 Redis 的 ZSET {@code cachepulse:delete-again} 里，分数是该删的时间。每个同步服务实例
 * 每隔 {@code cachepulse.delete-again-poll-ms} 用一个 Lua 脚本取出到点的键并删掉：取出和删除一步完成，
 * 几个实例同时取，同一个键只会被一个实例取走。实例重启、挂掉、换实例都不会丢掉还没执行的第二次删除；
 * 取的时候 Redis 出错，键还留在队列里，下一轮再删。</p>
 *
 * <p>只是兜底：队列里超过 {@value #MAX_PENDING_KEYS} 个键时不再加入并计数；加入失败只记日志，不影响 Kafka 位点。</p>
 */
@Slf4j
@Component
public class DelayedDeleter implements DisposableBean {
    static final int MAX_PENDING_KEYS = 100_000;
    /** 一次最多取多少个到点的键（Lua 的 unpack 有上限）。 */
    static final int CLAIM_BATCH = 500;
    /** 一轮最多取几次，积压很多时分几轮取完，不一直占着 Redis。 */
    private static final int MAX_CLAIMS_PER_POLL = 20;
    private static final long WARN_INTERVAL_MS = 10_000;

    /** ARGV[1]=该删的时间，ARGV[2]=队列上限，ARGV[3..]=键。已经在等的键取更晚的时间（ZADD GT，Redis 6.2+）。 */
    static final DefaultRedisScript<Long> SCHEDULE = new DefaultRedisScript<>("""
            local adding = #ARGV - 2
            if redis.call('ZCARD', KEYS[1]) + adding > tonumber(ARGV[2]) then
                return -1
            end
            for i = 3, #ARGV do
                redis.call('ZADD', KEYS[1], 'GT', ARGV[1], ARGV[i])
            end
            return adding
            """, Long.class);
    /** 取出到点的键并删掉。返回 {取出的个数, 删除时还存在的个数}，后者就是删完以后又被写回的。 */
    static final DefaultRedisScript<List> CLAIM = new DefaultRedisScript<>("""
            local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
            if #due == 0 then
                return {0, 0}
            end
            redis.call('ZREM', KEYS[1], unpack(due))
            return {#due, redis.call('DEL', unpack(due))}
            """, List.class);

    private final RedisTemplate<String, String> redis;
    private final String queueKey;
    private final long delayMs;
    private final LongSupplier clock;
    private final ScheduledExecutorService poller;
    private final AtomicLong lastWarnAt = new AtomicLong();
    private final Counter scheduled;
    private final Counter deleted;
    private final Counter dropped;
    private final Counter failed;

    @Autowired
    public DelayedDeleter(RedisTemplate<String, String> redis, MeterRegistry registry,
                          @Value("${cachepulse.delete-again-ms:1000}") long delayMs,
                          @Value("${cachepulse.delete-again-poll-ms:100}") long pollMs) {
        this(redis, registry, delayMs, pollMs, CacheKeys.DELETE_AGAIN, System::currentTimeMillis);
    }

    DelayedDeleter(RedisTemplate<String, String> redis, MeterRegistry registry, long delayMs, long pollMs,
                   String queueKey, LongSupplier clock) {
        this.redis = redis;
        this.queueKey = queueKey;
        this.delayMs = Math.max(0, delayMs);
        this.clock = clock;
        this.scheduled = Counter.builder("canal.cache.delete_again.scheduled")
                .description("Keys of plain rules queued for a second delete").register(registry);
        this.deleted = Counter.builder("canal.cache.delete_again.deleted")
                .description("Keys that existed again at the second delete (written back after the first)").register(registry);
        this.dropped = Counter.builder("canal.cache.delete_again.dropped")
                .description("Keys not queued for a second delete because the queue was full").register(registry);
        this.failed = Counter.builder("canal.cache.delete_again.failed")
                .description("Failed attempts to queue keys or to run due second deletes").register(registry);
        if (this.delayMs == 0 || redis == null) {
            this.poller = null;
        } else {
            this.poller = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "cache-delete-again");
                thread.setDaemon(true);
                return thread;
            });
            long interval = Math.max(10, pollMs);
            poller.scheduleWithFixedDelay(this::runDue, interval, interval, TimeUnit.MILLISECONDS);
        }
    }

    public static DelayedDeleter disabled() {
        return new DelayedDeleter(null, new SimpleMeterRegistry(), 0, 0, CacheKeys.DELETE_AGAIN,
                System::currentTimeMillis);
    }

    public long delayMs() {
        return delayMs;
    }

    public void schedule(Collection<String> keys) {
        if (poller == null || keys.isEmpty()) {
            return;
        }
        List<String> batch = List.copyOf(new LinkedHashSet<>(keys));
        List<String> args = new ArrayList<>(batch.size() + 2);
        args.add(String.valueOf(clock.getAsLong() + delayMs));
        args.add(String.valueOf(MAX_PENDING_KEYS));
        args.addAll(batch);
        try {
            Long added = redis.execute(SCHEDULE, List.of(queueKey), args.toArray());
            if (added == null || added < 0) {
                dropped.increment(batch.size());
                warn("Skipped the second delete of {} plain-rule keys: more than {} keys queued",
                        batch.size(), MAX_PENDING_KEYS);
            } else {
                scheduled.increment(added);
            }
        } catch (RuntimeException e) {
            failed.increment(batch.size());
            warn("Cannot queue the second delete of {} plain-rule keys: {}", batch.size(), e.toString());
        }
    }

    /** 取出到点的键删掉；积压多时一轮取几次。 */
    void runDue() {
        try {
            for (int claim = 0; claim < MAX_CLAIMS_PER_POLL; claim++) {
                List<?> result = redis.execute(CLAIM, List.of(queueKey),
                        String.valueOf(clock.getAsLong()), String.valueOf(CLAIM_BATCH));
                long claimed = number(result, 0);
                deleted.increment(number(result, 1));
                if (claimed < CLAIM_BATCH) {
                    return;
                }
            }
        } catch (RuntimeException e) {
            failed.increment();
            warn("Second delete of due plain-rule keys failed, they stay queued and are retried: {}", e.toString());
        }
    }

    /** 队列里还在等第二次删除的键数（所有实例共用）。 */
    long pendingKeys() {
        Long size = redis.opsForZSet().zCard(queueKey);
        return size == null ? 0 : size;
    }

    private static long number(List<?> result, int index) {
        if (result == null || result.size() <= index || !(result.get(index) instanceof Number value)) {
            return 0;
        }
        return value.longValue();
    }

    private void warn(String message, Object... args) {
        long now = System.currentTimeMillis();
        long last = lastWarnAt.get();
        if (now - last >= WARN_INTERVAL_MS && lastWarnAt.compareAndSet(last, now)) {
            log.warn(message, args);
        }
    }

    @Override
    public void destroy() {
        if (poller != null) {
            poller.shutdownNow();
        }
    }
}
