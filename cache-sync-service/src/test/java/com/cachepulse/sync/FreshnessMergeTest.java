package com.cachepulse.sync;

import com.cachepulse.cache.core.FreshnessSignal;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** 多个同步服务实例的新鲜度合成一个信号：每个分区都要有新鲜的实例负责。 */
class FreshnessMergeTest {

    @Test
    void freshOnlyWhenEveryPartitionHasAFreshOwner() {
        FreshnessSignal merged = FreshnessMerge.merge(List.of(
                entry("a", "FRESH", 7, List.of(0, 1, 2)),
                entry("b", "FRESH", 7, List.of(3, 4, 5))), "a");

        assertThat(merged).isEqualTo(new FreshnessSignal("FRESH", 7, "a"));
    }

    @Test
    void partitionWithoutAnOwnerIsStale() {
        FreshnessSignal merged = FreshnessMerge.merge(List.of(entry("a", "FRESH", 7, List.of(0, 1, 2))), "a");

        assertThat(merged.state()).isEqualTo("STALE");
    }

    @Test
    void anyOwnerBehindMakesItNotFresh() {
        FreshnessSignal merged = FreshnessMerge.merge(List.of(
                entry("a", "FRESH", 7, List.of(0, 1, 2)),
                entry("b", "STARTING", 7, List.of(3, 4, 5))), "a");

        assertThat(merged.state()).isEqualTo("STARTING");
    }

    @Test
    void duringHandoverBothOwnersMustBeFresh() {
        FreshnessSignal merged = FreshnessMerge.merge(List.of(
                entry("a", "FRESH", 7, List.of(0, 1, 2, 3, 4, 5)),
                entry("b", "STARTING", 7, List.of(3))), "a");

        assertThat(merged.state()).isEqualTo("STARTING");
    }

    @Test
    void registryVersionIsTheOldestLoadedOne() {
        FreshnessSignal merged = FreshnessMerge.merge(List.of(
                entry("a", "FRESH", 8, List.of(0, 1, 2)),
                entry("b", "FRESH", 7, List.of(3, 4, 5))), "a");

        assertThat(merged.registryVersion()).isEqualTo(7);
    }

    @Test
    void unknownPartitionsNeedEveryInstanceFresh() {
        assertThat(FreshnessMerge.merge(List.of(new InstanceFreshness("a", "FRESH", 1, List.of(), 0, 0)), "a").state())
                .isEqualTo("FRESH");
        assertThat(FreshnessMerge.merge(List.of(new InstanceFreshness("a", "FRESH", 1, List.of(), 0, 0),
                new InstanceFreshness("b", "STALE", 1, List.of(), 0, 0)), "a").state()).isEqualTo("STALE");
    }

    @Test
    void noLiveInstanceIsStale() {
        assertThat(FreshnessMerge.merge(List.of(), "a")).isEqualTo(new FreshnessSignal("STALE", -1, "a"));
    }

    private static InstanceFreshness entry(String instance, String state, long version, List<Integer> partitions) {
        return new InstanceFreshness(instance, state, version, partitions, 6, Long.MAX_VALUE);
    }
}
