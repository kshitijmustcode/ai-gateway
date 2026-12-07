package com.example.aigateway.ratelimit;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public final class RateLimiterService {

    public static final long NO_RETRY = -1;

    private static final String KEY_PREFIX = "gateway:rate-limit:v1:";
    private static final long MAX_TIMESTAMP_MS = (1L << 53) - 1 - 60_000;
    private static final RedisScript<?> SCRIPT =
            RedisScript.of(new ClassPathResource("redis/rate-limiter.lua"), List.class);

    private final StringRedisTemplate redis;

    public RateLimiterService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /**
     * Charges one request and its estimated tokens against the tenant's buckets.
     * Use a trusted gateway clock for the timestamp and a consistent policy per tenant.
     * Redis failures propagate so callers cannot mistake an unknown outcome for an allowance.
     */
    public Decision tryAcquire(String tenantId, long currentTimestampMs, int estimatedTokens,
                               int rpmLimit, int tpmLimit) {
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("tenantId must not be blank");
        }
        if (currentTimestampMs < 0 || currentTimestampMs > MAX_TIMESTAMP_MS) {
            throw new IllegalArgumentException("currentTimestampMs is out of range");
        }
        if (estimatedTokens < 0 || rpmLimit <= 0 || tpmLimit <= 0) {
            throw new IllegalArgumentException("estimatedTokens must be nonnegative and limits must be positive");
        }

        Object result = redis.execute(SCRIPT, List.of(KEY_PREFIX + tenantId),
                Long.toString(currentTimestampMs), Integer.toString(estimatedTokens),
                Integer.toString(rpmLimit), Integer.toString(tpmLimit));
        if (!(result instanceof List<?> reply) || reply.size() != 2 || !(reply.get(0) instanceof Long status)
                || !(reply.get(1) instanceof Long value)) {
            throw new IllegalStateException("Invalid Redis rate limiter response");
        }
        if (status == 1 && value >= 0) {
            return new Allowed(value);
        }
        if (status == 0 && (value == NO_RETRY || value > 0)) {
            return new Rejected(value);
        }
        throw new IllegalStateException("Invalid Redis rate limiter decision");
    }

    public sealed interface Decision permits Allowed, Rejected {}

    public record Allowed(long remainingTokens) implements Decision {}

    /** A retry delay in milliseconds, or {@link #NO_RETRY} when the estimate exceeds capacity. */
    public record Rejected(long retryAfterMs) implements Decision {}
}
