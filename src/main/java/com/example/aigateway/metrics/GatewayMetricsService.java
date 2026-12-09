package com.example.aigateway.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public final class GatewayMetricsService {

    public static final String TIMING_ATTRIBUTE = "gateway.streamTiming";

    public enum CacheResult { HIT, MISS, BYPASS }
    public enum Source { CACHE, UPSTREAM }
    public enum ProviderStatus { SUCCESS, FALLBACK, ERROR }

    private final MeterRegistry registry;
    private final Map<Source, Timer> ttft;
    private final Map<CacheResult, Counter> cacheRequests;

    public GatewayMetricsService(MeterRegistry registry) {
        this.registry = registry;
        ttft = Map.of(Source.CACHE, timer("cache"), Source.UPSTREAM, timer("upstream"));
        cacheRequests = Map.of(
                CacheResult.HIT, registry.counter("gateway.cache.requests", "result", "hit"),
                CacheResult.MISS, registry.counter("gateway.cache.requests", "result", "miss"),
                CacheResult.BYPASS, registry.counter("gateway.cache.requests", "result", "bypass"));
    }

    private Timer timer(String source) {
        return Timer.builder("gateway.ttft.seconds")
                .description("Time from chat request arrival to its first SSE flush")
                .tag("source", source)
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofMinutes(2))
                .publishPercentileHistogram()
                .register(registry);
    }

    public StreamTiming startStreamTiming() {
        return new StreamTiming(Timer.start(registry));
    }

    public void cacheRequest(CacheResult result) {
        cacheRequests.get(result).increment();
    }

    public void rateLimitRejected(String tenant) {
        rejectionCounter(tenant).increment();
    }

    public void registerTenant(String tenant) {
        rejectionCounter(tenant);
    }

    private Counter rejectionCounter(String tenant) {
        return registry.counter("gateway.rate_limit.rejections", "tenant", tenant);
    }

    public void registerProviderRoute(String provider, String route) {
        for (ProviderStatus status : ProviderStatus.values()) {
            providerCounter(provider, route, status);
        }
    }

    public void providerRequest(String provider, String route, ProviderStatus status) {
        providerCounter(provider, route, status).increment();
    }

    private Counter providerCounter(String provider, String route, ProviderStatus status) {
        return registry.counter("gateway.provider.requests", "provider", provider, "route", route,
                "status", status.name().toLowerCase(Locale.ROOT));
    }

    public final class StreamTiming {

        private final Timer.Sample sample;
        private final AtomicBoolean recorded = new AtomicBoolean();
        private volatile Source source;

        private StreamTiming(Timer.Sample sample) {
            this.sample = sample;
        }

        public void source(Source source) {
            this.source = source;
        }

        public void firstChunkFlushed() {
            Source selected = source;
            if (selected != null && recorded.compareAndSet(false, true)) {
                sample.stop(ttft.get(selected));
            }
        }
    }
}
