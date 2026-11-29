package com.cachepulse.sync;

import com.cachepulse.cache.annotation.CacheStrategy;
import com.cachepulse.cache.core.CacheGroups;
import com.cachepulse.cache.core.PrimaryKeySink;
import com.cachepulse.cache.model.AutoCacheConfig;
import com.cachepulse.common.kafka.CanalConnectorWrapper;
import com.cachepulse.common.model.KafkaCanalRecord;
import com.cachepulse.common.parser.BinlogParser;
import com.cachepulse.common.parser.FlatMessageBinlogParser;
import com.cachepulse.sync.diagnostics.TraceCollector;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.Message;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.RedisTemplate;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** docs/design/zero-intrusion.md：只登记规则的表也按 binlog 删缓存；表被清空、事件进死信时按前缀清。 */
class PlainRuleInvalidationTest {
    private final CanalConnectorWrapper connector = mock(CanalConnectorWrapper.class);
    private final CanalConnectorWrapper.PartitionConsumer consumer = mock(CanalConnectorWrapper.PartitionConsumer.class);
    private final CacheGroups groups = mock(CacheGroups.class, CALLS_REAL_METHODS);
    private final RedisTemplate<String, String> redis = mock(RedisTemplate.class);
    private final CacheNamespacePurger purger = mock(CacheNamespacePurger.class);
    private final DeadLetterStore deadLetters = mock(DeadLetterStore.class);
    private final DelayedDeleter deleteAgain = mock(DelayedDeleter.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final PlainKeyRules rules = new PlainKeyRules(List.of(
            new PlainKeyRules.Rule("demo_db.inventory", List.of("inventory::#id", "inventory-sku:#sku"))));
    private final CanalCacheSyncService sync = new CanalCacheSyncService(connector, new BinlogParser(),
            new FlatMessageBinlogParser(), groups, mock(VersionControllerWithLua.class), mock(BigKeyDetector.class),
            redis, new ObjectMapper(), metrics, new TraceCollector(), deadLetters, purger, CdcHeartbeatMonitor.disabled(),
            mock(PrimaryKeySink.class), rules, deleteAgain);

    @Test
    void rowChangeDeletesTheKeysOfBothImagesThenSchedulesTheSecondDeleteBeforeAcknowledging() {
        when(consumer.getRecordsWithoutAck()).thenReturn(List.of(recordOf(entry("demo_db", "inventory",
                CanalEntry.RowChange.newBuilder().setEventType(CanalEntry.EventType.UPDATE).addRowDatas(
                        CanalEntry.RowData.newBuilder()
                                .addBeforeColumns(key("id", "7")).addBeforeColumns(column("sku", "A"))
                                .addAfterColumns(key("id", "8")).addAfterColumns(column("sku", "A"))).build().toByteString()))));
        Set<String> keys = Set.of("inventory::7", "inventory::8", "inventory-sku:A");
        when(redis.delete(anyCollection())).thenReturn(2L);

        assertThat(sync.processBatch(consumer)).isTrue();

        var order = inOrder(redis, deleteAgain, consumer);
        order.verify(redis).delete(keys);
        order.verify(deleteAgain).schedule(keys);
        order.verify(consumer).ack();
        assertThat(metrics.get("canal.cache.deleted").counter().count()).isEqualTo(2);
        assertThat(metrics.get("canal.events.processed").counter().count()).isEqualTo(1);
    }

    @Test
    void tablesWithoutAGroupOrARuleAreIgnored() {
        when(consumer.getRecordsWithoutAck()).thenReturn(List.of(recordOf(row("other_db", "inventory", key("id", "7")),
                row("demo_db", "orders", key("id", "7")))));

        assertThat(sync.processBatch(consumer)).isTrue();

        verify(consumer).ack();
        verifyNoInteractions(redis, deleteAgain, purger);
    }

    @Test
    void truncatePurgesEveryRulePrefixBeforeAcknowledging() {
        when(consumer.getRecordsWithoutAck()).thenReturn(List.of(recordOf(entry("demo_db", "inventory",
                CanalEntry.RowChange.newBuilder().setEventType(CanalEntry.EventType.TRUNCATE).setIsDdl(true)
                        .setSql("TRUNCATE TABLE inventory").build().toByteString()))));
        when(purger.purgePrefix(anyString())).thenReturn(3L);

        assertThat(sync.processBatch(consumer)).isTrue();

        var order = inOrder(purger, consumer);
        order.verify(purger).purgePrefix("inventory::");
        order.verify(purger).purgePrefix("inventory-sku:");
        order.verify(consumer).ack();
        assertThat(metrics.get("canal.cache.purged").counter().count()).isEqualTo(6);
    }

    @Test
    void rowWhoseKeyCannotBeBuiltIsPurgedBeforeTheDeadLetterIsWrittenAndTheBatchAcknowledged() {
        // 主键没有标记：拼不出 inventory::#id，事件进死信；不知道该删哪个键，先按前缀清掉整段
        when(consumer.getRecordsWithoutAck()).thenReturn(List.of(recordOf(row("demo_db", "inventory", column("id", "7")))));

        assertThat(sync.processBatch(consumer)).isTrue();

        var order = inOrder(purger, deadLetters, consumer);
        order.verify(purger).purgePrefix("inventory::");
        order.verify(purger).purgePrefix("inventory-sku:");
        order.verify(deadLetters).recordAll(argThat(list -> list.size() == 1
                && "MISSING_PRIMARY_KEY".equals(list.get(0).reason())));
        order.verify(consumer).ack();
        verify(redis, never()).delete(anyCollection());
    }

    @Test
    void malformedEntryOfAStarterGroupPurgesTheGroupBeforeTheDeadLetterIsWritten() {
        // 以前进死信只记录，Starter 分组的旧值要等过期；现在和零入侵规则一样，确认前整组清掉
        AutoCacheConfig users = new AutoCacheConfig();
        users.setDatabase("demo_db");
        users.setTable("users");
        users.setIdField("id");
        users.setKeyTemplate("user:#id");
        users.setStrategy(CacheStrategy.DELETE_MODE);
        when(groups.getConfig("users")).thenReturn(users);
        when(consumer.getRecordsWithoutAck()).thenReturn(List.of(recordOf(
                entry("demo_db", "users", ByteString.copyFrom(new byte[]{10, 5, 1})))));
        when(purger.purge("users", users)).thenReturn(4L);

        assertThat(sync.processBatch(consumer)).isTrue();

        var order = inOrder(purger, deadLetters, consumer);
        order.verify(purger).purge("users", users);
        order.verify(deadLetters).recordAll(argThat(list -> list.size() == 1));
        order.verify(consumer).ack();
        verify(purger, never()).purgePrefix(anyString());
        assertThat(metrics.get("canal.cache.dead_letter_purged").counter().count()).isEqualTo(4);
    }

    @Test
    void purgeFailureRollsTheBatchBackBeforeAnyDeadLetterIsWritten() {
        when(consumer.getRecordsWithoutAck()).thenReturn(List.of(recordOf(row("demo_db", "inventory", column("id", "7")))));
        when(purger.purgePrefix(anyString())).thenThrow(new IllegalStateException("Redis unavailable"));

        assertThatThrownBy(() -> sync.processBatch(consumer)).isInstanceOf(IllegalStateException.class);

        verifyNoInteractions(deadLetters);
        verify(consumer, never()).ack();
    }

    @Test
    void rulesNeedEntryMessagesBecauseFlatMessagesCarryNoDatabaseOrKeyFlags() {
        when(connector.isFlatMessageMode()).thenReturn(true);

        assertThatThrownBy(sync::start).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("flat-message=false");
    }

    private static KafkaCanalRecord recordOf(CanalEntry.Entry... entries) {
        return new KafkaCanalRecord("example", 0, 1L, new Message(1L, List.of(entries)));
    }

    private static CanalEntry.Entry row(String schema, String table, CanalEntry.Column... columns) {
        CanalEntry.RowData.Builder row = CanalEntry.RowData.newBuilder();
        for (CanalEntry.Column column : columns) {
            row.addAfterColumns(column);
        }
        return entry(schema, table, CanalEntry.RowChange.newBuilder().setEventType(CanalEntry.EventType.INSERT)
                .addRowDatas(row).build().toByteString());
    }

    private static CanalEntry.Column key(String name, String value) {
        return CanalEntry.Column.newBuilder().setName(name).setValue(value).setIsKey(true).build();
    }

    private static CanalEntry.Column column(String name, String value) {
        return CanalEntry.Column.newBuilder().setName(name).setValue(value).build();
    }

    private static CanalEntry.Entry entry(String schema, String table, ByteString storeValue) {
        return CanalEntry.Entry.newBuilder()
                .setHeader(CanalEntry.Header.newBuilder().setSchemaName(schema).setTableName(table)
                        .setLogfileName("mysql-bin.000001").setLogfileOffset(100L))
                .setEntryType(CanalEntry.EntryType.ROWDATA).setStoreValue(storeValue).build();
    }
}
