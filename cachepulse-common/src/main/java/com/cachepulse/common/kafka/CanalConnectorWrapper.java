package com.cachepulse.common.kafka;

import com.cachepulse.common.model.KafkaCanalRecord;

import com.alibaba.otter.canal.protocol.FlatMessage;
import com.alibaba.otter.canal.protocol.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * MQ 版本的 Canal Kafka 连接工厂。
 *
 * <p>当前实现按消费线程创建独立 connector：一个消费线程对应一个
 * KafkaCanalConnector，由 Kafka consumer group 分配 partition，避免多个线程共享 Kafka consumer。</p>
 */
@Slf4j
@Component
public class CanalConnectorWrapper {

    @Value("${canal.mq.kafka.servers}")
    private String kafkaServers;

    @Value("${canal.mq.kafka.topic:${canal.destination:example}}")
    private String topic;

    @Value("${canal.mq.kafka.group-id:cachepulse-cache-sync}")
    private String groupId;

    @Value("${canal.mq.kafka.partition-count:1}")
    private int partitionCount;

    /**
     * 本实例开几个消费线程，0 表示每个分区一个。开多个实例分摊分区时，各实例的线程数加起来等于分区数，
     * Kafka 才会给每个实例分到差不多一样多的分区；线程比分区多时，多出来的线程分不到分区、空等。
     */
    @Value("${canal.mq.kafka.consumer-threads:0}")
    private int consumerThreads;

    @Value("${canal.mq.kafka.batch-size:100}")
    private Integer batchSize;

    @Value("${canal.mq.kafka.poll-timeout-ms:0}")
    private long pollTimeoutMs;

    @Value("${canal.mq.kafka.flat-message:false}")
    private boolean flatMessage;

    /**
     * 创建一个 Canal Kafka consumer，partition 固定传 null，使用 Kafka consumer group 自动分配分区。
     */
    public PartitionConsumer createPartitionConsumer() {
        if (com.cachepulse.common.platform.PlatformProperties.LEGACY_GROUPS.contains(groupId)) {
            throw new IllegalArgumentException("Consumer group belongs to the original project: " + groupId);
        }
        RetryableKafkaCanalConnector connector = new RetryableKafkaCanalConnector(
                kafkaServers,
                topic,
                groupId,
                batchSize,
                flatMessage
        );
        connector.connect();
        connector.subscribe();
        log.info("已连接 Canal Kafka topic: {}, group: {}, partition: auto", topic, groupId);
        return new PartitionConsumer(connector, pollTimeoutMs);
    }

    public PartitionConsumer createArchiveConsumer(String archiveGroupId) {
        return createPlatformConsumer(archiveGroupId);
    }

    /**
     * 归档、投递各用自己的消费组读同一个 topic：Message 模式，新消费组从最早的消息开始。
     * 消费组不能和缓存同步的消费组相同，否则会和缓存同步抢分区。
     */
    public PartitionConsumer createPlatformConsumer(String archiveGroupId) {
        if (flatMessage) {
            throw new IllegalArgumentException("Platform archiving requires flat-message=false");
        }
        if (archiveGroupId == null || archiveGroupId.isBlank() || groupId.equals(archiveGroupId)) {
            throw new IllegalArgumentException("Archive group must be non-empty and different from the cache group");
        }
        RetryableKafkaCanalConnector connector = new RetryableKafkaCanalConnector(
                kafkaServers, topic, archiveGroupId, batchSize, false, "earliest");
        connector.connect();
        connector.subscribe();
        return new PartitionConsumer(connector, pollTimeoutMs);
    }

    /**
     * 需要启动的消费线程数。
     */
    public int getConsumerThreadCount() {
        return consumerThreads > 0 ? consumerThreads : Math.max(1, partitionCount);
    }

    public boolean isFlatMessageMode() {
        return flatMessage;
    }

    public static class PartitionConsumer implements AutoCloseable {
        private final RetryableKafkaCanalConnector connector;
        private final long pollTimeoutMs;
        private volatile boolean connected = true;

        PartitionConsumer(RetryableKafkaCanalConnector connector, long pollTimeoutMs) {
            this.connector = connector;
            this.pollTimeoutMs = pollTimeoutMs;
        }

        public List<FlatMessage> getFlatMessagesWithoutAck() {
            ensureConnected();
            return connector.getFlatListWithoutAck(pollTimeoutMs, TimeUnit.MILLISECONDS);
        }

        public List<Message> getMessagesWithoutAck() {
            ensureConnected();
            return connector.getListWithoutAck(pollTimeoutMs, TimeUnit.MILLISECONDS);
        }

        public List<KafkaCanalRecord> getRecordsWithoutAck() {
            ensureConnected();
            return connector.getRecordsWithoutAck(pollTimeoutMs, TimeUnit.MILLISECONDS);
        }

        /** 这个消费者现在分到的分区号。必须在调用 poll 的同一个线程里调。 */
        public Set<Integer> assignedPartitions() {
            ensureConnected();
            return connector.assignedPartitions();
        }

        public void ack() {
            if (connected) {
                connector.ack();
            }
        }

        public void rollback() {
            if (connected) {
                connector.rollback();
            }
        }

        @Override
        public void close() {
            if (connected) {
                connector.disconnect();
                connected = false;
                log.info("已断开 Canal Kafka consumer");
            }
        }

        private void ensureConnected() {
            if (!connected) {
                throw new IllegalStateException("尚未连接 Canal Kafka consumer");
            }
        }
    }
}
