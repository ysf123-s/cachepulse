package com.cachepulse.delivery;

import com.cachepulse.common.platform.PlatformProperties;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 投递发送（docs/design/ha-and-isolation.md 第 2 节）。以前一个线程按任务编号一条条发，一个慢接收端每次卡满超时，
 * 排在它后面的所有推送都跟着等。现在：
 * <ul>
 *   <li>按接收端分开领任务，每个接收端同时最多推 {@code max-concurrency} 条，名额满了就跳过它，先领别的接收端的；</li>
 *   <li>领到的任务交给 {@code send-threads} 个发送线程，发 HTTP 时不占数据库连接；</li>
 *   <li>每个接收端一个断路器：最近 {@code breaker-failures} 次全部失败就停推 {@code breaker-open-seconds} 秒，
 *       之后先放 1 条试；停推期间任务留在表里，不扣重试次数；</li>
 *   <li>重试间隔乘 0.5～1.5 的随机数，接收端恢复时积压的重试不会同一刻涌过去。</li>
 * </ul>
 * 同一订阅、同一行的推送按顺序由领任务的 SQL 保证（{@link DeliveryStore#claimTasksForTarget}）。
 * 名额按本实例在内存里计数，投递服务只跑一个实例。
 */
public class DeliveryExecutor implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(DeliveryExecutor.class);
    /** 接收端的响应只存前 500 个字符做摘要，多读一些留给多字节字符，其余不读。 */
    static final int RESPONSE_BODY_LIMIT = 4096;

    /** 一次推送对断路器来说算什么。 */
    enum Outcome {
        /** 接收端回了 2xx，或者回了 3xx、4xx（接收端活着，只是这条不收）。 */
        ANSWERED,
        /** 超时、连不上、5xx、429：算接收端的失败。 */
        RECEIVER_FAILED,
        /** 没发出去（存的内容坏了、被中断）：不算接收端的好坏。 */
        NOT_SENT
    }

    /** 一个接收端：正在推几条、断路器。 */
    static final class Lane {
        final String target;
        final AtomicInteger inFlight = new AtomicInteger();
        final CircuitBreaker breaker;

        Lane(String target, CircuitBreaker breaker) {
            this.target = target;
            this.breaker = breaker;
        }
    }

    private record Claim(DeliveryTask task, Lane lane) { }

    private final PlatformProperties properties;
    private final DeliveryStore store;
    private final HttpClient httpClient;
    private final ObjectMapper json;
    private final String instanceId;
    private final CircuitBreakerRegistry breakers;
    private final Map<String, Lane> lanes = new ConcurrentHashMap<>();
    private final AtomicInteger rotation = new AtomicInteger();
    private final ThreadPoolExecutor senders;

    public DeliveryExecutor(PlatformProperties properties, DeliveryStore store,
                            HttpClient httpClient, ObjectMapper json) {
        this.properties = properties;
        this.store = store;
        this.httpClient = httpClient != null ? httpClient : HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        this.json = json;
        this.instanceId = "exec-" + UUID.randomUUID().toString().substring(0, 8);
        PlatformProperties.Dispatch dispatch = properties.getDispatch();
        this.breakers = CircuitBreakerRegistry.of(CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(dispatch.getBreakerFailures())
                .minimumNumberOfCalls(dispatch.getBreakerFailures())
                .failureRateThreshold(100)
                .waitDurationInOpenState(Duration.ofSeconds(dispatch.getBreakerOpenSeconds()))
                .permittedNumberOfCallsInHalfOpenState(1)
                .build());
        AtomicInteger threadNo = new AtomicInteger(1);
        this.senders = new ThreadPoolExecutor(dispatch.getSendThreads(), dispatch.getSendThreads(), 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), runnable -> {
                    Thread thread = new Thread(runnable, "delivery-send-" + threadNo.getAndIncrement());
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /** 定时领任务交给发送线程；每个接收端只领它空出来的名额，所以排队的任务不会多于名额总数。 */
    @Scheduled(fixedDelayString = "${platform.dispatch-delay-ms:200}")
    public void dispatchPending() { submitAvailable(); }

    int submitAvailable() {
        int submitted = 0;
        for (Claim claim : claimRound(Integer.MAX_VALUE)) {
            try {
                senders.execute(() -> run(claim));
                submitted++;
            } catch (RejectedExecutionException e) {
                // 正在停机：任务留着租约，过期后重新领
                claim.lane().inFlight.decrementAndGet();
                claim.lane().breaker.releasePermission();
            }
        }
        return submitted;
    }

    /** 在当前线程里领、发最多 max 条，返回发了几条。测试和手动触发用，同样按接收端分名额、看断路器。 */
    public int dispatch(int max) {
        int processed = 0;
        while (processed < max && !Thread.currentThread().isInterrupted()) {
            List<Claim> claims = claimRound(max - processed);
            if (claims.isEmpty()) break;
            for (Claim claim : claims) {
                run(claim);
                processed++;
            }
        }
        return processed;
    }

    /** 轮流从各接收端领任务：每轮换一个接收端打头，每个接收端最多领到它的空名额，断路器打开的跳过。 */
    private List<Claim> claimRound(int limit) {
        List<String> targets = store.dueTargets();
        List<Claim> claims = new ArrayList<>();
        if (targets.isEmpty()) return claims;
        int start = Math.floorMod(rotation.getAndIncrement(), targets.size());
        for (int i = 0; i < targets.size() && claims.size() < limit; i++) {
            Lane lane = lane(targets.get((start + i) % targets.size()));
            int wanted = Math.min(properties.maxConcurrency(lane.target) - lane.inFlight.get(), limit - claims.size());
            int permits = 0;
            while (permits < wanted && lane.breaker.tryAcquirePermission()) {
                permits++;
            }
            if (permits == 0) continue;
            List<DeliveryTask> tasks;
            try {
                tasks = store.claimTasksForTarget(instanceId, lane.target, permits, properties.getLeaseSeconds());
            } catch (RuntimeException e) {
                for (int p = 0; p < permits; p++) lane.breaker.releasePermission();
                throw e;
            }
            for (int p = tasks.size(); p < permits; p++) {
                lane.breaker.releasePermission();
            }
            for (DeliveryTask task : tasks) {
                lane.inFlight.incrementAndGet();
                claims.add(new Claim(task, lane));
            }
        }
        return claims;
    }

    private void run(Claim claim) {
        long started = System.nanoTime();
        Outcome outcome = Outcome.NOT_SENT;
        try {
            outcome = executeTask(claim.task());
        } finally {
            claim.lane().inFlight.decrementAndGet();
            long elapsed = System.nanoTime() - started;
            switch (outcome) {
                case ANSWERED -> claim.lane().breaker.onSuccess(elapsed, TimeUnit.NANOSECONDS);
                case RECEIVER_FAILED -> claim.lane().breaker.onError(elapsed, TimeUnit.NANOSECONDS,
                        new IOException("Delivery to " + claim.lane().target + " failed"));
                case NOT_SENT -> claim.lane().breaker.releasePermission();
            }
        }
    }

    private Lane lane(String target) {
        return lanes.computeIfAbsent(target, name -> {
            CircuitBreaker breaker = breakers.circuitBreaker(name);
            breaker.getEventPublisher().onStateTransition(event -> log.warn("Delivery target {} circuit {}: {}",
                    name, event.getStateTransition(), event.getStateTransition().getToState() == CircuitBreaker.State.OPEN
                            ? "pausing deliveries for " + properties.getDispatch().getBreakerOpenSeconds() + " s"
                            : "deliveries resume"));
            return new Lane(name, breaker);
        });
    }

    /** 各接收端现在正在推几条、断路器状态。 */
    public Map<String, String> targetStates() {
        Map<String, String> states = new TreeMap<>();
        lanes.forEach((name, lane) -> states.put(name, lane.breaker.getState() + ", in flight " + lane.inFlight.get()));
        return states;
    }

    @Override
    public void close() {
        senders.shutdownNow();
    }

    /**
     * Append one attempt to a failed task, retaining its delivery ID and attempt history.
     */
    public DeliveryTask manualRetry(long taskId) {
        DeliveryTask task = store.findDeliveryTask(taskId);
        if (task == null) {
            throw new NoSuchElementException("Delivery task not found: " + taskId);
        }
        if (!"FAILED".equalsIgnoreCase(task.status())) {
            throw new IllegalStateException("Task is in '" + task.status() + "' state; only FAILED tasks can be manually retried");
        }

        boolean reset = store.resetTaskForRetry(taskId);
        if (!reset) {
            throw new IllegalStateException("Failed to reset task; status may have changed concurrently");
        }
        return store.findDeliveryTask(taskId);
    }

    private Outcome executeTask(DeliveryTask task) {
        int attemptNum = task.attemptCount() + 1;
        long startNanos = System.nanoTime();

        int timeoutMs = 5000;
        PlatformProperties.TargetConfig targetConfig = properties.getTargets().get(task.targetName());
        if (targetConfig != null && targetConfig.getTimeoutMs() > 0) {
            timeoutMs = targetConfig.getTimeoutMs();
        }

        HttpResponse<String> response = null;
        Exception error = null;
        CompletableFuture<HttpResponse<String>> pending = null;

        try {
            String payload = buildHttpPayload(task, attemptNum);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(task.targetUrl()))
                    .timeout(Duration.ofMillis(timeoutMs))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .header("X-Delivery-Id", task.deliveryId())
                    .header("X-Event-Id", task.eventId())
                    .POST(HttpRequest.BodyPublishers.ofString(payload))
                    .build();

            // HttpRequest.timeout 只管到收到响应头；接收端发完头再慢慢发内容时会一直等。
            // 整次发送（连接、等响应、读内容）共用一个期限，内容只读前 RESPONSE_BODY_LIMIT 字节（设计文档 14.1 第 20 条）。
            pending = httpClient.sendAsync(request, responseBody(RESPONSE_BODY_LIMIT));
            response = pending.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            if (pending != null) pending.cancel(true);
            Thread.currentThread().interrupt();
            return Outcome.NOT_SENT; // Keep the lease for restart recovery; no fabricated HTTP result.
        } catch (TimeoutException e) {
            pending.cancel(true);
            error = new HttpTimeoutException("No complete response within " + timeoutMs + " ms");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            error = cause instanceof Exception exception ? exception : new IOException(cause);
        } catch (RuntimeException e) {
            // 存的事件内容坏了、地址不合法等：记一次失败，不再让任务一直卡在 IN_FLIGHT、每个租约周期重来一遍
            error = e;
        }

        long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
        if (!handleExecutionResult(task, attemptNum, durationMs, response, error)) {
            log.warn("Delivery result for task {} was discarded: its lease expired or was taken over after {} ms",
                    task.taskId(), durationMs);
        }
        if (response != null) {
            int code = response.statusCode();
            return code == 429 || code >= 500 ? Outcome.RECEIVER_FAILED : Outcome.ANSWERED;
        }
        return error instanceof IOException ? Outcome.RECEIVER_FAILED : Outcome.NOT_SENT;
    }

    /** 只留前 limit 字节，够了就停止读取并关闭连接；结果按 UTF-8 解码，截断处可能多一个替换字符。 */
    static HttpResponse.BodyHandler<String> responseBody(int limit) {
        return info -> new LimitedBodySubscriber(limit);
    }

    private static final class LimitedBodySubscriber implements HttpResponse.BodySubscriber<String> {
        private final int limit;
        private final ByteArrayOutputStream received = new ByteArrayOutputStream();
        private final CompletableFuture<String> body = new CompletableFuture<>();
        private Flow.Subscription subscription;

        LimitedBodySubscriber(int limit) {
            this.limit = limit;
        }

        @Override
        public CompletionStage<String> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(1);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            if (body.isDone()) {
                return;
            }
            for (ByteBuffer buffer : buffers) {
                int take = Math.min(buffer.remaining(), limit - received.size());
                byte[] bytes = new byte[take];
                buffer.get(bytes);
                received.write(bytes, 0, take);
                if (received.size() >= limit) {
                    subscription.cancel();
                    complete();
                    return;
                }
            }
            subscription.request(1);
        }

        @Override
        public void onError(Throwable throwable) {
            body.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            complete();
        }

        private void complete() {
            body.complete(received.toString(StandardCharsets.UTF_8));
        }
    }

    private boolean handleExecutionResult(DeliveryTask task, int attemptNum, long durationMs,
                                          HttpResponse<String> response, Exception error) {
        Integer statusCode = response != null ? response.statusCode() : null;
        String responseSummary = response != null && response.body() != null
                ? truncate(response.body().trim(), 500) : null;
        String errorSummary = error != null ? truncate(error.getClass().getSimpleName() + ": " + error.getMessage(), 500) : null;

        if (statusCode != null && statusCode >= 200 && statusCode < 300) {
            // Success (2xx)
            DeliveryAttempt attempt = new DeliveryAttempt(
                    0L, task.taskId(), attemptNum, "SUCCEEDED", statusCode, durationMs,
                    null, responseSummary, null, Instant.now().toString()
            );
            return store.finishDelivery(task, attempt);
        }

        // Failure handling
        boolean isRetryable = false;
        String failureReason;

        if (error != null) {
            isRetryable = (error instanceof IOException || error instanceof HttpTimeoutException);
            failureReason = errorSummary;
        } else if (statusCode != null) {
            if (statusCode == 429 || statusCode >= 500) {
                isRetryable = true;
                failureReason = "HTTP " + statusCode + (responseSummary != null ? " - " + responseSummary : "");
            } else if (statusCode >= 300 && statusCode < 400) {
                isRetryable = false;
                failureReason = "HTTP " + statusCode + " Redirection not followed";
            } else {
                // Other 4xx
                isRetryable = false;
                failureReason = "HTTP " + statusCode + " Client Error" + (responseSummary != null ? " - " + responseSummary : "");
            }
        } else {
            failureReason = "Unknown error";
        }

        if (isRetryable && attemptNum < task.maxAttempts()) {
            // Schedule next retry with exponential backoff
            long backoffSeconds = Math.min(300, properties.getBackoffInitialSeconds() * (1L << Math.min(attemptNum - 1, 9)));
            // 乘 0.5～1.5 的随机数：同一时刻失败的一批任务不会在同一时刻一起重试
            long backoffMs = (long) (backoffSeconds * 1000 * (0.5 + ThreadLocalRandom.current().nextDouble()));
            Instant nextRetry = Instant.now().plusMillis(backoffMs);

            DeliveryAttempt attempt = new DeliveryAttempt(
                    0L, task.taskId(), attemptNum, "RETRY_WAIT", statusCode, durationMs,
                    failureReason, responseSummary, nextRetry.toString(), Instant.now().toString()
            );
            return store.finishDelivery(task, attempt);
        } else {
            // Final failure
            DeliveryAttempt attempt = new DeliveryAttempt(
                    0L, task.taskId(), attemptNum, "FAILED", statusCode, durationMs,
                    failureReason, responseSummary, null, Instant.now().toString()
            );
            return store.finishDelivery(task, attempt);
        }
    }

    private String buildHttpPayload(DeliveryTask task, int attemptNum) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("deliveryId", task.deliveryId());
        map.put("eventId", task.eventId());
        map.put("subscriptionId", task.subscriptionId());
        map.put("targetName", task.targetName());
        map.put("attempt", attemptNum);
        map.put("timestamp", System.currentTimeMillis());

        try {
            map.put("event", json.readValue(task.eventPayload(), Object.class));
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Stored delivery payload is invalid", e);
        }

        try {
            return json.writeValueAsString(map);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode delivery payload", e);
        }
    }

    private static String truncate(String text, int maxLength) {
        if (text == null) return null;
        return text.length() <= maxLength ? text : text.substring(0, maxLength);
    }
}
