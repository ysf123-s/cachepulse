package com.cachepulse.sync;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 本实例现在分到的 Kafka 分区。多个同步服务实例用同一个消费组时，Kafka 把分区分给各实例；
 * 心跳和新鲜度只能对本实例分到的分区负责。
 *
 * <p>每个消费线程在自己 poll 之后上报（KafkaConsumer 不能跨线程调用），这里取所有线程的并集。
 * 还没有线程上报过时返回 null，表示不知道（FlatMessage 模式、单元测试），调用方按配置的分区数处理。</p>
 */
@Component
public class PartitionAssignments {
    private final Map<Object, Set<Integer>> byConsumer = new ConcurrentHashMap<>();
    private volatile boolean tracking;

    public void report(Object consumer, Set<Integer> partitions) {
        byConsumer.put(consumer, Set.copyOf(partitions));
        tracking = true;
    }

    public void remove(Object consumer) {
        byConsumer.remove(consumer);
    }

    /** 所有消费线程分到的分区，从小到大；还没有线程上报过时返回 null。 */
    public Set<Integer> current() {
        if (!tracking) {
            return null;
        }
        Set<Integer> all = new TreeSet<>();
        byConsumer.values().forEach(all::addAll);
        return all;
    }
}
