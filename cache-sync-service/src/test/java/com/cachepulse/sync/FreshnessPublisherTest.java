package com.cachepulse.sync;

import com.cachepulse.cache.core.CacheKeys;
import com.cachepulse.cache.core.FreshnessSignal;
import com.cachepulse.cache.core.GroupRegistry;
import com.cachepulse.sync.CdcHeartbeatMonitor.State;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class FreshnessPublisherTest {
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final ValueOperations<String, String> values = mock(ValueOperations.class);
    private final CdcHeartbeatMonitor heartbeat = mock(CdcHeartbeatMonitor.class);
    private final ObjectMapper json = new ObjectMapper();

    @ParameterizedTest
    @CsvSource({"FRESH,FRESH", "WRITE_FAILING,WRITE_FAILING", "DISABLED,FRESH",
            "STALE,STALE", "STARTING,STARTING"})
    void writesStateAndLoadedRegistryVersion(State state, String expected) throws Exception {
        GroupRegistry registry = mock(GroupRegistry.class);
        when(registry.version()).thenReturn(7L);
        when(registry.loadAll()).thenReturn(Map.of());
        RegistryCacheGroups groups = new RegistryCacheGroups(registry);
        groups.refresh();
        when(redis.opsForValue()).thenReturn(values);
        when(heartbeat.state()).thenReturn(state);

        new FreshnessPublisher(redis, json, heartbeat, groups, "cache-sync-service:18091", 3_000).publish();

        ArgumentCaptor<String> written = ArgumentCaptor.forClass(String.class);
        verify(values).set(eq(CacheKeys.FRESHNESS), written.capture(), eq(Duration.ofMillis(3_000)));
        FreshnessSignal signal = json.readValue(written.getValue(), FreshnessSignal.class);
        assertThat(signal).isEqualTo(new FreshnessSignal(expected, 7, "cache-sync-service:18091"));
        assertThat(signal.fresh()).isEqualTo(state == State.FRESH || state == State.DISABLED);
    }

    @Test
    void coordinatedInstancesReportThemselvesAndTheWriterMergesLiveOnes() throws Exception {
        GroupRegistry registry = mock(GroupRegistry.class);
        when(registry.version()).thenReturn(7L);
        when(registry.loadAll()).thenReturn(Map.of());
        RegistryCacheGroups groups = new RegistryCacheGroups(registry);
        groups.refresh();
        HashOperations<String, Object, Object> hashes = mock(HashOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(redis.opsForHash()).thenReturn(hashes);
        when(heartbeat.state()).thenReturn(State.FRESH);
        when(heartbeat.coordinated()).thenReturn(true);
        when(heartbeat.isWriter()).thenReturn(true);
        when(heartbeat.assignedPartitions()).thenReturn(Set.of(0, 1, 2));
        when(heartbeat.expectedPartitions()).thenReturn(6);
        String other = json.writeValueAsString(new InstanceFreshness("b", "FRESH", 7, List.of(3, 4, 5), 6, 2_000_000));
        String expired = json.writeValueAsString(new InstanceFreshness("c", "FRESH", 7, List.of(3), 6, 999_999));
        Map<Object, Object> table = new HashMap<>(Map.of("b", other, "c", expired));
        doAnswer(invocation -> table.put(invocation.getArgument(1), invocation.getArgument(2)))
                .when(hashes).put(eq(CacheKeys.FRESHNESS_INSTANCES), any(), any());
        when(hashes.entries(CacheKeys.FRESHNESS_INSTANCES)).thenAnswer(invocation -> new HashMap<>(table));

        new FreshnessPublisher(redis, json, heartbeat, groups, "a", 3_000, () -> 1_000_000L).publish();

        InstanceFreshness mine = json.readValue(table.get("a").toString(), InstanceFreshness.class);
        assertThat(mine).isEqualTo(new InstanceFreshness("a", "FRESH", 7, List.of(0, 1, 2), 6, 1_003_000));
        verify(hashes).delete(CacheKeys.FRESHNESS_INSTANCES, "c");
        ArgumentCaptor<String> written = ArgumentCaptor.forClass(String.class);
        verify(values).set(eq(CacheKeys.FRESHNESS), written.capture(), eq(Duration.ofMillis(3_000)));
        assertThat(json.readValue(written.getValue(), FreshnessSignal.class))
                .isEqualTo(new FreshnessSignal("FRESH", 7, "a"));
    }

    @Test
    void coordinatedNonWriterDoesNotTouchTheMergedSignal() throws Exception {
        RegistryCacheGroups groups = new RegistryCacheGroups(mock(GroupRegistry.class));
        HashOperations<String, Object, Object> hashes = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashes);
        when(heartbeat.state()).thenReturn(State.FRESH);
        when(heartbeat.coordinated()).thenReturn(true);
        when(heartbeat.isWriter()).thenReturn(false);

        new FreshnessPublisher(redis, json, heartbeat, groups, "b", 3_000, () -> 1_000_000L).publish();

        verify(hashes).put(eq(CacheKeys.FRESHNESS_INSTANCES), eq("b"), any());
        verify(redis, never()).opsForValue();
    }

    @ParameterizedTest
    @CsvSource({"FRESH", "STALE"})
    void registryNotLoadedYetIsReportedAsMinusOne(State state) throws Exception {
        RegistryCacheGroups groups = new RegistryCacheGroups(mock(GroupRegistry.class));
        when(redis.opsForValue()).thenReturn(values);
        when(heartbeat.state()).thenReturn(state);

        new FreshnessPublisher(redis, json, heartbeat, groups, "i", 3_000).publish();

        ArgumentCaptor<String> written = ArgumentCaptor.forClass(String.class);
        verify(values).set(eq(CacheKeys.FRESHNESS), written.capture(), eq(Duration.ofMillis(3_000)));
        assertThat(json.readValue(written.getValue(), FreshnessSignal.class).registryVersion()).isEqualTo(-1);
    }
}
