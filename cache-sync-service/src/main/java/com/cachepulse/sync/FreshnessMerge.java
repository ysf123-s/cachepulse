package com.cachepulse.sync;

import com.cachepulse.cache.core.FreshnessSignal;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * 把各实例的新鲜度合成接入方读的那一个信号。
 *
 * <p>每个分区都要有活着的实例负责，并且负责它的实例都是 FRESH，才算新鲜；有一个分区没人负责
 * （实例挂了、Kafka 正在重新分配），就不新鲜，接入方绕过缓存。分区换人的那一刻，新旧两个实例可能同时
 * 报同一个分区，这时只要有一个不是 FRESH 就按不新鲜算。注册表版本取最小的：任何实例都可能接手
 * 任何分区，所有实例都读到新的分组，接入方才能启用它。</p>
 */
final class FreshnessMerge {
    static final String FRESH = "FRESH";
    static final String STALE = "STALE";

    private FreshnessMerge() { }

    static FreshnessSignal merge(Collection<InstanceFreshness> live, String mergedBy) {
        if (live.isEmpty()) {
            return new FreshnessSignal(STALE, -1, mergedBy);
        }
        long version = live.stream().mapToLong(InstanceFreshness::registryVersion).min().getAsLong();
        int partitionCount = live.stream().mapToInt(InstanceFreshness::partitionCount).max().orElse(0);
        return new FreshnessSignal(state(live, partitionCount), version, mergedBy);
    }

    private static String state(Collection<InstanceFreshness> live, int partitionCount) {
        if (partitionCount <= 0) {
            // 都不知道分到哪些分区（FlatMessage 模式、刚启动）：所有实例都新鲜才算新鲜
            return live.stream().map(InstanceFreshness::state).filter(state -> !FRESH.equals(state))
                    .findFirst().orElse(FRESH);
        }
        Map<Integer, String> byPartition = new HashMap<>();
        for (InstanceFreshness entry : live) {
            for (int partition : entry.partitions()) {
                byPartition.merge(partition, entry.state(), (a, b) -> FRESH.equals(a) ? b : a);
            }
        }
        for (int partition = 0; partition < partitionCount; partition++) {
            String state = byPartition.get(partition);
            if (state == null) {
                return STALE;
            }
            if (!FRESH.equals(state)) {
                return state;
            }
        }
        return FRESH;
    }
}
