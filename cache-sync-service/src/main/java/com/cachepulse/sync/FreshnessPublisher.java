package com.cachepulse.sync;

import com.cachepulse.cache.core.CacheKeys;
import com.cachepulse.cache.core.FreshnessSignal;
import com.cachepulse.sync.CdcHeartbeatMonitor.State;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * 每 200ms 把新鲜度写到 Redis，过期时间 3 秒。同步服务停了，信号 3 秒内消失，接入方随即绕过缓存。
 *
 * <p>心跳开启时按多实例处理：每个实例把自己的状态和分到的分区写进 {@code cachepulse:freshness:instances}，
 * 拿到心跳写入锁的实例再把它们合成接入方读的 {@code cachepulse:freshness}（{@link FreshnessMerge}），
 * 接入方不用改。只有一个实例时，它就是写入者，结果和以前一样。心跳关闭时直接写自己的状态。</p>
 */
@Slf4j
@Component
public class FreshnessPublisher {
    /** 所有实例都停了以后，实例表自己消失。 */
    private static final Duration INSTANCES_TTL = Duration.ofMinutes(1);

    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final CdcHeartbeatMonitor heartbeat;
    private final RegistryCacheGroups groups;
    private final String instance;
    private final Duration ttl;
    private final LongSupplier clock;

    @Autowired
    public FreshnessPublisher(StringRedisTemplate redis, ObjectMapper json, CdcHeartbeatMonitor heartbeat,
                              RegistryCacheGroups groups,
                              @Value("${spring.application.name}:${server.port:0}") String instance,
                              @Value("${cachepulse.freshness.ttl-ms:3000}") long ttlMs) {
        this(redis, json, heartbeat, groups, instance, ttlMs, System::currentTimeMillis);
    }

    FreshnessPublisher(StringRedisTemplate redis, ObjectMapper json, CdcHeartbeatMonitor heartbeat,
                       RegistryCacheGroups groups, String instance, long ttlMs, LongSupplier clock) {
        this.redis = redis;
        this.json = json;
        this.heartbeat = heartbeat;
        this.groups = groups;
        this.instance = instance;
        this.ttl = Duration.ofMillis(ttlMs);
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${cachepulse.freshness.publish-ms:200}")
    public void publish() {
        State state = heartbeat.state();
        String signalState = state == State.DISABLED ? State.FRESH.name() : state.name();
        try {
            if (!heartbeat.coordinated()) {
                new FreshnessSignal(signalState, groups.loadedVersion(), instance).write(redis, json, ttl);
                return;
            }
            long now = clock.getAsLong();
            Set<Integer> assigned = heartbeat.assignedPartitions();
            InstanceFreshness mine = new InstanceFreshness(instance, signalState, groups.loadedVersion(),
                    assigned == null ? List.of() : List.copyOf(new java.util.TreeSet<>(assigned)),
                    assigned == null ? 0 : heartbeat.expectedPartitions(), now + ttl.toMillis());
            redis.opsForHash().put(CacheKeys.FRESHNESS_INSTANCES, instance, json.writeValueAsString(mine));
            redis.expire(CacheKeys.FRESHNESS_INSTANCES, INSTANCES_TTL);
            if (heartbeat.isWriter()) {
                FreshnessMerge.merge(liveEntries(now), instance).write(redis, json, ttl);
            }
        } catch (RuntimeException | JsonProcessingException e) {
            log.debug("Cannot publish freshness signal: {}", e.toString());
        }
    }

    /** 还没过期的实例；过期的顺手删掉。 */
    private List<InstanceFreshness> liveEntries(long now) {
        List<InstanceFreshness> live = new ArrayList<>();
        for (Map.Entry<Object, Object> entry : redis.opsForHash().entries(CacheKeys.FRESHNESS_INSTANCES).entrySet()) {
            InstanceFreshness parsed = parse(entry.getValue());
            if (parsed == null || parsed.expiresAtMs() <= now) {
                redis.opsForHash().delete(CacheKeys.FRESHNESS_INSTANCES, entry.getKey());
            } else {
                live.add(parsed);
            }
        }
        return live;
    }

    private InstanceFreshness parse(Object value) {
        try {
            return value == null ? null : json.readValue(value.toString(), InstanceFreshness.class);
        } catch (JsonProcessingException e) {
            return null;
        }
    }

    /** 正常停机时先把自己从实例表里拿掉，写入者合并时马上不再算这个实例的分区。 */
    @PreDestroy
    public void stop() {
        if (!heartbeat.coordinated()) {
            return;
        }
        try {
            redis.opsForHash().delete(CacheKeys.FRESHNESS_INSTANCES, instance);
        } catch (RuntimeException e) {
            log.debug("Cannot remove freshness entry {}: {}", instance, e.toString());
        }
    }
}
