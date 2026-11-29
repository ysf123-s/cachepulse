package com.cachepulse.sync;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 延迟双删：零入侵规则的键删完以后，隔 {@code cachepulse.delete-again-ms} 再删一次（docs/design/zero-intrusion.md）。
 * 挡住"改库前查到旧值、删完以后才写回"的大部分情况；比这更晚的写回挡不住，要防住得接 Starter 用令牌。
 *
 * <p>只是兜底：待删的键超过 {@value #MAX_PENDING_KEYS} 个时丢掉并计数，同步服务重启也会丢掉还没执行的；
 * 第二次删失败只记日志，不影响 Kafka 位点。</p>
 */
@Slf4j
@Component
public class DelayedDeleter implements DisposableBean {
    static final int MAX_PENDING_KEYS = 100_000;
    private static final long WARN_INTERVAL_MS = 10_000;

    private final RedisTemplate<String, String> redis;
    private final long delayMs;
    private final ScheduledExecutorService scheduler;
    private final AtomicInteger pendingKeys = new AtomicInteger();
    private final AtomicLong lastWarnAt = new AtomicLong();
    private final Counter scheduled;
    private final Counter deleted;
    private final Counter dropped;
    private final Counter failed;

    @Autowired
    public DelayedDeleter(RedisTemplate<String, String> redis, MeterRegistry registry,
                          @Value("${cachepulse.delete-again-ms:1000}") long delayMs) {
        this.redis = redis;
        this.delayMs = Math.max(0, delayMs);
        this.scheduler = this.delayMs == 0 ? null : Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "cache-delete-again");
            thread.setDaemon(true);
            return thread;
        });
        this.scheduled = Counter.builder("canal.cache.delete_again.scheduled")
                .description("Keys of plain rules scheduled for a second delete").register(registry);
        this.deleted = Counter.builder("canal.cache.delete_again.deleted")
                .description("Keys that existed again at the second delete (written back after the first)").register(registry);
        this.dropped = Counter.builder("canal.cache.delete_again.dropped")
                .description("Keys not deleted a second time because too many were pending").register(registry);
        this.failed = Counter.builder("canal.cache.delete_again.failed")
                .description("Keys whose second delete failed").register(registry);
    }

    public static DelayedDeleter disabled() {
        return new DelayedDeleter(null, new SimpleMeterRegistry(), 0);
    }

    public long delayMs() {
        return delayMs;
    }

    public void schedule(Collection<String> keys) {
        if (scheduler == null || keys.isEmpty()) {
            return;
        }
        List<String> batch = List.copyOf(keys);
        if (pendingKeys.addAndGet(batch.size()) > MAX_PENDING_KEYS) {
            drop(batch, "more than " + MAX_PENDING_KEYS + " keys pending");
            return;
        }
        try {
            scheduler.schedule(() -> deleteAgain(batch), delayMs, TimeUnit.MILLISECONDS);
            scheduled.increment(batch.size());
        } catch (RejectedExecutionException e) {
            drop(batch, "scheduler stopped");
        }
    }

    private void deleteAgain(List<String> batch) {
        try {
            Long removed = redis.delete(batch);
            deleted.increment(removed == null ? 0 : removed);
        } catch (RuntimeException e) {
            failed.increment(batch.size());
            log.warn("Second delete of {} plain-rule keys failed: {}", batch.size(), e.toString());
        } finally {
            pendingKeys.addAndGet(-batch.size());
        }
    }

    private void drop(List<String> batch, String reason) {
        pendingKeys.addAndGet(-batch.size());
        dropped.increment(batch.size());
        long now = System.currentTimeMillis();
        long last = lastWarnAt.get();
        if (now - last >= WARN_INTERVAL_MS && lastWarnAt.compareAndSet(last, now)) {
            log.warn("Skipped the second delete of {} plain-rule keys: {}", batch.size(), reason);
        }
    }

    int pendingKeys() {
        return pendingKeys.get();
    }

    @Override
    public void destroy() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }
}
