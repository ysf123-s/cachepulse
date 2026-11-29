package com.cachepulse.sync;

import com.cachepulse.cache.core.CacheGroups;
import com.cachepulse.cache.core.PrimaryKeySink;
import com.cachepulse.common.kafka.CanalConnectorWrapper;
import com.cachepulse.common.model.BinlogEvent;
import com.cachepulse.common.parser.BinlogParser;
import com.cachepulse.common.parser.FlatMessageBinlogParser;
import com.cachepulse.sync.diagnostics.TraceCollector;

import com.alibaba.otter.canal.protocol.CanalEntry.EventType;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static com.cachepulse.sync.PlainKeyRulesTest.event;
import static com.cachepulse.sync.PlainKeyRulesTest.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

/** 真实 Redis：业务自己写的字符串缓存被按规则删掉，删完再写回的旧值被第二次删除挡掉，前缀清理不限类型。 */
@EnabledIfSystemProperty(named = "cache.test.redis.host", matches = ".+")
class PlainRuleRedisTest {
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;
    private String base;
    private DelayedDeleter deleteAgain;
    private final List<String> ownedKeys = new ArrayList<>();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    @BeforeEach
    void setUp() {
        factory = CacheFillRedisTest.connectionFactory(System.getProperty("cache.test.redis.host"));
        redis = new StringRedisTemplate(factory);
        base = "plain-test-" + UUID.randomUUID() + ":";
    }

    @AfterEach
    void tearDown() {
        if (deleteAgain != null) {
            deleteAgain.destroy();
        }
        redis.delete(ownedKeys);
        factory.destroy();
        metrics.close();
    }

    @Test
    void stringKeyWrittenByTheBusinessIsDeletedAndAStaleWriteBackIsDeletedAgain() {
        PlainKeyRules rules = new PlainKeyRules(List.of(
                new PlainKeyRules.Rule("demo_db.inventory", List.of(base + "inventory::#id"))));
        deleteAgain = new DelayedDeleter(redis, metrics, 500, 50, own("delete-again-queue"), System::currentTimeMillis);
        CanalCacheSyncService sync = new CanalCacheSyncService(mock(CanalConnectorWrapper.class), new BinlogParser(),
                new FlatMessageBinlogParser(), mock(CacheGroups.class, CALLS_REAL_METHODS),
                mock(VersionControllerWithLua.class), mock(BigKeyDetector.class), redis, new ObjectMapper(), metrics,
                new TraceCollector(), mock(DeadLetterStore.class), mock(CacheNamespacePurger.class),
                CdcHeartbeatMonitor.disabled(), mock(PrimaryKeySink.class), rules, deleteAgain);
        String key = own("inventory::7");
        redis.opsForValue().set(key, "{\"id\":7,\"availableQty\":5}");

        sync.handleEvent(event("inventory", EventType.UPDATE,
                row("id", "7", "available_qty", "5"), row("id", "7", "available_qty", "6")));

        assertThat(redis.hasKey(key)).isFalse();
        // 改库前查到的旧值，删完以后才写回：第二次删除把它清掉
        redis.opsForValue().set(key, "{\"id\":7,\"availableQty\":5}");
        await().atMost(Duration.ofSeconds(3)).until(() -> !redis.hasKey(key));
        assertThat(metrics.get("canal.cache.delete_again.deleted").counter().count()).isEqualTo(1);
    }

    @Test
    void prefixPurgeRemovesEveryTypeUnderThePrefixAndNothingElse() {
        String prefix = base + "inventory::";
        for (int id = 1; id <= 120; id++) {
            redis.opsForValue().set(own("inventory::" + id), "v");
        }
        redis.opsForHash().put(own("inventory::hash"), "data", "v");
        redis.opsForSet().add(own("inventory::set"), "v");
        String neighbour = own("inventory2::1");
        redis.opsForValue().set(neighbour, "v");
        String other = own("department:1");
        redis.opsForValue().set(other, "v");

        long deleted = new CacheNamespacePurger(redis, new CacheBrowseService(redis)).purgePrefix(prefix);

        assertThat(deleted).isEqualTo(122);
        assertThat(redis.hasKey(prefix + "1")).isFalse();
        assertThat(redis.hasKey(prefix + "hash")).isFalse();
        assertThat(redis.hasKey(prefix + "set")).isFalse();
        assertThat(redis.hasKey(neighbour)).isTrue();
        assertThat(redis.hasKey(other)).isTrue();
    }

    private String own(String suffix) {
        String key = base + suffix;
        ownedKeys.add(key);
        return key;
    }
}
