package com.cachepulse.sync;

import java.util.List;

/**
 * 一个同步服务实例自己的新鲜度，存在 {@code cachepulse:freshness:instances} 里。
 *
 * @param partitions     本实例现在分到的分区；不知道时为空
 * @param partitionCount 分区总数；不知道分到哪些分区时为 0
 * @param expiresAtMs    过了这个时间还没更新，说明实例停了或卡住，合并时不再算它
 */
public record InstanceFreshness(String instance, String state, long registryVersion, List<Integer> partitions,
                                int partitionCount, long expiresAtMs) {
}
