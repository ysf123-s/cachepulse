package com.cachepulse.delivery;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static com.cachepulse.delivery.DeliveryTestFixture.inserted;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * 推送隔离（docs/design/ha-and-isolation.md 第 2 节）：慢接收端只占自己的名额，同一行按顺序推，一直失败的接收端熔断。
 * 用本机真实的 HTTP 服务。
 */
class DeliveryIsolationTest {
    private final AtomicInteger slowNow = new AtomicInteger();
    private final AtomicInteger slowMax = new AtomicInteger();
    private final AtomicInteger flakyStatus = new AtomicInteger(500);
    private final AtomicInteger flakyCalls = new AtomicInteger();
    private DeliveryTestFixture f;
    private HttpServer server;
    private ExecutorService serverThreads;
    private DeliveryExecutor executor;
    private long offset = 1;

    @BeforeEach
    void setUp() throws Exception {
        f = new DeliveryTestFixture();
        f.properties.setMaxAttempts(10);
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/slow", exchange -> {
            slowMax.accumulateAndGet(slowNow.incrementAndGet(), Math::max);
            try {
                Thread.sleep(1_500);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            } finally {
                slowNow.decrementAndGet();
            }
            reply(exchange, 200);
        });
        server.createContext("/fast", exchange -> reply(exchange, 200));
        server.createContext("/flaky", exchange -> {
            flakyCalls.incrementAndGet();
            reply(exchange, flakyStatus.get());
        });
        serverThreads = Executors.newCachedThreadPool();
        server.setExecutor(serverThreads);
        server.start();
    }

    @AfterEach
    void tearDown() {
        if (executor != null) {
            executor.close();
        }
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @Test
    @Timeout(20)
    void slowTargetUsesOnlyItsOwnSlotsAndDoesNotDelayOthers() {
        target("slow", "/slow");
        target("fast", "/fast");
        for (int i = 1; i <= 6; i++) {
            publish(String.valueOf(i));
        }
        executor = new DeliveryExecutor(f.properties, f.store, null, f.json);
        // 和线上的定时任务一样，每 50 ms 领一次
        var ticker = Executors.newSingleThreadScheduledExecutor();
        try {
            long started = System.nanoTime();
            ticker.scheduleWithFixedDelay(executor::submitAvailable, 0, 50, java.util.concurrent.TimeUnit.MILLISECONDS);
            await().atMost(Duration.ofSeconds(3)).until(() -> status("sub-fast", "SUCCEEDED") == 6);
            long fastDoneMs = (System.nanoTime() - started) / 1_000_000;

            // 慢接收端每条 1.5 秒；快的 6 条在慢的第一批推完之前就全部推完
            assertThat(fastDoneMs).isLessThan(1_500);
            assertThat(status("sub-slow", "SUCCEEDED")).isZero();
            await().atMost(Duration.ofSeconds(10)).until(() -> status("sub-slow", "SUCCEEDED") == 6);
            assertThat(slowMax.get()).isEqualTo(2);
        } finally {
            ticker.shutdownNow();
        }
    }

    @Test
    void sameRowIsDeliveredInOrder() {
        target("fast", "/fast");
        publish("1");
        publish("1");
        publish("2");

        List<DeliveryTask> first = f.store.claimTasksForTarget("w", "fast", 10, 30);
        assertThat(first).extracting(DeliveryTask::taskId).hasSize(2);
        long laterForRowOne = f.store.listDeliveryTasks("PENDING", "sub-fast", null, 10).get(0).taskId();
        assertThat(first).extracting(DeliveryTask::taskId).doesNotContain(laterForRowOne);

        DeliveryTask rowOne = first.stream().filter(task -> task.taskId() < laterForRowOne).findFirst().orElseThrow();
        f.store.finishDelivery(rowOne, new DeliveryAttempt(0L, rowOne.taskId(), 1, "SUCCEEDED", 200, 1L, null, null,
                null, java.time.Instant.now().toString()));

        assertThat(f.store.claimTasksForTarget("w", "fast", 10, 30)).extracting(DeliveryTask::taskId)
                .containsExactly(laterForRowOne);
    }

    @Test
    void earlierRowStillRetryingHoldsBackItsLaterChange() {
        target("fast", "/fast");
        publish("1");
        publish("1");
        DeliveryTask earlier = f.store.claimTasksForTarget("w", "fast", 1, 30).get(0);
        f.store.finishDelivery(earlier, new DeliveryAttempt(0L, earlier.taskId(), 1, "RETRY_WAIT", 503, 1L, "HTTP 503",
                null, java.time.Instant.now().plusSeconds(60).toString(), java.time.Instant.now().toString()));

        assertThat(f.store.claimTasksForTarget("w", "fast", 10, 30)).isEmpty();
    }

    @Test
    void newDeliveriesGoBeforeDueRetries() {
        target("fast", "/fast");
        publish("1");
        publish("2");
        DeliveryTask retrying = f.store.claimTasksForTarget("w", "fast", 1, 30).get(0);
        f.store.finishDelivery(retrying, new DeliveryAttempt(0L, retrying.taskId(), 1, "RETRY_WAIT", 503, 1L, "HTTP 503",
                null, java.time.Instant.now().minusSeconds(1).toString(), java.time.Instant.now().toString()));

        List<DeliveryTask> next = f.store.claimTasksForTarget("w", "fast", 1, 30);

        assertThat(next).singleElement().satisfies(task -> {
            assertThat(task.taskId()).isGreaterThan(retrying.taskId());
            assertThat(task.attemptCount()).isZero();
        });
    }

    @Test
    @Timeout(20)
    void failingTargetIsPausedWithoutUsingUpAttemptsThenProbedAndResumed() {
        f.properties.getDispatch().setBreakerFailures(2);
        f.properties.getDispatch().setBreakerOpenSeconds(1);
        target("flaky", "/flaky");
        for (int i = 1; i <= 4; i++) {
            publish(String.valueOf(i));
        }
        executor = new DeliveryExecutor(f.properties, f.store, null, f.json);

        assertThat(executor.dispatch(10)).isEqualTo(2);
        assertThat(flakyCalls.get()).isEqualTo(2);
        assertThat(executor.targetStates().get("flaky")).startsWith("OPEN");
        assertThat(executor.dispatch(10)).isZero();
        assertThat(f.store.listDeliveryTasks("PENDING", "sub-flaky", null, 10))
                .hasSize(2).allSatisfy(task -> assertThat(task.attemptCount()).isZero());

        flakyStatus.set(200);
        await().pollDelay(Duration.ofMillis(1_000)).atMost(Duration.ofSeconds(3))
                .until(() -> executor.dispatch(10) > 0);
        executor.dispatch(10);

        assertThat(status("sub-flaky", "SUCCEEDED")).isEqualTo(2);
        assertThat(executor.targetStates().get("flaky")).startsWith("CLOSED");
    }

    private void target(String name, String path) {
        f.target(name, "http://127.0.0.1:" + server.getAddress().getPort() + path);
        f.subscribe("sub-" + name, name, "INSERT", true);
    }

    private void publish(String id) {
        f.publish(f.record(offset++, f.rows(CanalEntry.EventType.INSERT, inserted(id, "A"))));
    }

    private long status(String subscription, String status) {
        return f.store.listDeliveryTasks(status, subscription, null, 100).size();
    }

    private static void reply(com.sun.net.httpserver.HttpExchange exchange, int status) throws java.io.IOException {
        byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }
}
