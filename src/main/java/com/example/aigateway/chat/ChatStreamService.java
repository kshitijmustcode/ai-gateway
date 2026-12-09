package com.example.aigateway.chat;

import com.example.aigateway.auth.TenantContext;
import com.example.aigateway.metrics.GatewayMetricsService;
import com.example.aigateway.metrics.GatewayMetricsService.CacheResult;
import com.example.aigateway.metrics.GatewayMetricsService.Source;
import com.example.aigateway.ratelimit.RateLimiterService;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

@Service
final class ChatStreamService {

    private static final Logger log = LoggerFactory.getLogger(ChatStreamService.class);
    private static final long STREAM_TIMEOUT_MILLIS = Duration.ofMinutes(2).toMillis();

    private final RateLimiterService rateLimiter;
    private final ChatCache cache;
    private final SemanticRouter router;
    private final ProviderChain providers;
    private final GatewayMetricsService metrics;
    private final ObjectMapper json;
    private final AsyncTaskExecutor executor;

    ChatStreamService(RateLimiterService rateLimiter, ChatCache cache, SemanticRouter router,
                      ProviderChain providers, GatewayMetricsService metrics, ObjectMapper json,
                      @Qualifier("applicationTaskExecutor") AsyncTaskExecutor executor) {
        this.rateLimiter = rateLimiter;
        this.cache = cache;
        this.router = router;
        this.providers = providers;
        this.metrics = metrics;
        this.json = json;
        this.executor = executor;
    }

    SseEmitter stream(ChatCompletionRequest request, TenantContext tenant,
                      GatewayMetricsService.StreamTiming timing, HttpServletResponse response) {
        checkQuota(request, tenant, response);

        var entry = cache.candidate(tenant, request);
        if (entry.isPresent()) {
            var answer = cache.find(entry.get());
            if (answer.isPresent()) {
                metrics.cacheRequest(CacheResult.HIT);
                timing.source(Source.CACHE);
                response.setHeader("X-Cache", "HIT");
                return open(output -> replay(answer.get(), output));
            }
            metrics.cacheRequest(CacheResult.MISS);
            response.setHeader("X-Cache", "MISS");
        } else {
            metrics.cacheRequest(CacheResult.BYPASS);
        }
        timing.source(Source.UPSTREAM);

        var route = router.classify(request);
        response.setHeader("X-Gateway-Route", route.name());
        return open(output -> relay(request, route, entry.orElse(null), output));
    }

    private void checkQuota(ChatCompletionRequest request, TenantContext tenant, HttpServletResponse response) {
        RateLimiterService.Decision decision;
        try {
            // Approximate prompt tokens from message JSON bytes, including message framing.
            int estimatedTokens = Math.ceilDiv(json.writeValueAsBytes(request.messages()).length, 3);
            decision = rateLimiter.tryAcquire(tenant.tenantId(), System.currentTimeMillis(),
                    estimatedTokens, tenant.rpmLimit(), tenant.tpmLimit());
        } catch (DataAccessException failure) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Rate limiter unavailable", failure);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Unable to estimate prompt tokens", failure);
        }

        if (decision instanceof RateLimiterService.Rejected rejected) {
            metrics.rateLimitRejected(tenant.tenantId());
            boolean oversized = rejected.retryAfterMs() == RateLimiterService.NO_RETRY;
            long retrySeconds = oversized ? 60 : Math.max(1, Math.ceilDiv(rejected.retryAfterMs(), 1_000L));
            response.setHeader("X-Rate-Limit-Source", "gateway");
            response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(retrySeconds));
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS,
                    oversized ? "Prompt exceeds the tenant's token capacity" : "Tenant rate limit exceeded");
        }
    }

    private SseEmitter open(Consumer<Downstream> action) {
        var emitter = new SseEmitter(STREAM_TIMEOUT_MILLIS);
        var output = new Downstream(emitter);
        var task = new FutureTask<Void>(() -> {
            try {
                action.accept(output);
            } catch (ResponseStatusException failure) {
                output.fail(failure);
            } catch (RuntimeException failure) {
                log.debug("Chat stream failed ({})", failure.getClass().getSimpleName());
                output.fail(new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Chat stream failed"));
            }
        }, null);
        emitter.onTimeout(() -> task.cancel(true));
        emitter.onError(error -> {
            if (!output.completed.get()) {
                task.cancel(true);
            }
        });
        emitter.onCompletion(() -> {
            if (!output.completed.get()) {
                task.cancel(true);
            }
        });
        executor.execute(task);
        return emitter;
    }

    private void relay(ChatCompletionRequest request, SemanticRouter.Route route,
                       ChatCache.Entry entry, Downstream output) {
        var capture = entry == null ? null : cache.new Capture(request.model());
        boolean finished = providers.stream(route, request, data -> {
            if (!output.send(data)) {
                return false;
            }
            if (capture != null) {
                capture.accept(data);
            }
            return true;
        }, () -> output.started);

        if (finished) {
            output.complete();
            if (capture != null) {
                capture.answer().ifPresent(answer -> cache.save(entry, answer));
            }
        }
    }

    private void replay(ChatCache.Answer answer, Downstream output) {
        String id = "chatcmpl-cache-" + UUID.randomUUID();
        long created = Instant.now().getEpochSecond();
        var content = new CachedChunk(id, created, answer.model(),
                List.of(new CachedChoice(0, Map.of("role", "assistant", "content", answer.text()), null)));
        var stop = new CachedChunk(id, created, answer.model(),
                List.of(new CachedChoice(0, Map.of(), "stop")));
        if (output.send(cache.encode(content)) && output.send(cache.encode(stop))
                && output.send(OpenAiSseClient.DONE)) {
            output.complete();
        }
    }

    private record CachedChunk(String id, long created, String model, List<CachedChoice> choices) {
        @JsonProperty("object")
        String objectType() {
            return "chat.completion.chunk";
        }
    }

    private record CachedChoice(int index, Map<String, String> delta,
                                @JsonProperty("finish_reason") String finishReason) {}

    private static final class Downstream {

        private final SseEmitter emitter;
        private final AtomicBoolean completed = new AtomicBoolean();
        private boolean connected = true;
        private boolean started;

        private Downstream(SseEmitter emitter) {
            this.emitter = emitter;
        }

        private boolean send(String data) {
            if (Thread.currentThread().isInterrupted()) {
                return false;
            }
            try {
                emitter.send(SseEmitter.event().data(data));
                started = true;
                return true;
            } catch (IOException | IllegalStateException disconnected) {
                // The servlet container handles the failed write. Returning closes the upstream body.
                connected = false;
                return false;
            }
        }

        private void complete() {
            completed.set(true);
            emitter.complete();
        }

        private void fail(ResponseStatusException failure) {
            if (connected && !completed.get() && !Thread.currentThread().isInterrupted()) {
                if (started) {
                    complete(); // The client sees an incomplete stream because [DONE] was never sent.
                } else {
                    emitter.completeWithError(failure);
                }
            }
        }
    }
}
