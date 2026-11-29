package com.cachepulse.sync;

import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.List;

/**
 * 心跳写入锁：多个同步服务实例里只让一个写心跳行、合并新鲜度信号。
 *
 * <p>两个实例写同一批心跳行时，后写的值可能比基线旧，会被当成重复投递忽略，下一次比较就误报丢消息
 * （设计文档第 6.5 节）。所以同一时间只能有一个写入者。持有者每次写心跳前续期；它停了或卡住，锁在
 * {@code ttlMs} 后过期，别的实例下一次心跳时抢到锁接着写。接着写的实例写同一批行，前镜像就是上一个
 * 写入者最后写的值，丢失检测的基线不会断。</p>
 */
@Slf4j
public class HeartbeatWriterLock {
    /** 自己持有就续期；没人持有就拿下；别人持有就返回 0。 */
    private static final DefaultRedisScript<Long> ACQUIRE = new DefaultRedisScript<>("""
            local owner = redis.call('GET', KEYS[1])
            if owner == ARGV[1] then
                redis.call('PEXPIRE', KEYS[1], ARGV[2])
                return 1
            end
            if not owner then
                redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
                return 1
            end
            return 0
            """, Long.class);
    /** 只删自己持有的锁，不会删掉过期后被别人拿到的锁。 */
    private static final DefaultRedisScript<Long> RELEASE = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('DEL', KEYS[1])
            end
            return 0
            """, Long.class);

    private final RedisTemplate<String, String> redis;
    private final String key;
    private final String owner;
    private final long ttlMs;
    private volatile boolean held;

    public HeartbeatWriterLock(RedisTemplate<String, String> redis, String key, String owner, long ttlMs) {
        if (ttlMs <= 0) {
            throw new IllegalArgumentException("Writer lock TTL must be positive");
        }
        this.redis = redis;
        this.key = key;
        this.owner = owner;
        this.ttlMs = ttlMs;
    }

    /** 拿锁或续期。Redis 出错时抛出，调用方按"写心跳失败"处理。 */
    public boolean tryAcquire() {
        try {
            held = Long.valueOf(1).equals(redis.execute(ACQUIRE, List.of(key), owner, String.valueOf(ttlMs)));
        } catch (RuntimeException e) {
            held = false;
            throw e;
        }
        return held;
    }

    /** 正常停机时放掉锁，别的实例不用等过期。 */
    public void release() {
        if (!held) {
            return;
        }
        held = false;
        try {
            redis.execute(RELEASE, List.of(key), owner);
        } catch (RuntimeException e) {
            log.debug("Cannot release heartbeat writer lock, it expires in {} ms: {}", ttlMs, e.toString());
        }
    }

    /** 上一次拿锁或续期是否成功。 */
    public boolean held() {
        return held;
    }

    public String owner() {
        return owner;
    }
}
