package com.example.aigateway.ratelimit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers(disabledWithoutDocker = true)
class RateLimiterServiceTest {

    private static final long NOW = 1_800_000_000_000L;

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis/redis-stack:latest"))
            .withExposedPorts(6379);

    private static LettuceConnectionFactory connection;
    private static RateLimiterService limiter;

    @BeforeAll
    static void connect() {
        connection = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        connection.afterPropertiesSet();
        limiter = new RateLimiterService(new StringRedisTemplate(connection));
    }

    @AfterAll
    static void disconnect() {
        if (connection != null) {
            connection.destroy();
        }
    }

    @Test
    void rejectedRequestsDoNotSpendEitherBudget() {
        assertThat(limiter.tryAcquire("refund-free", NOW, 10, 2, 10))
                .isEqualTo(new RateLimiterService.Allowed(0));
        assertThat(limiter.tryAcquire("refund-free", NOW, 1, 2, 10))
                .isEqualTo(new RateLimiterService.Rejected(6_000));
        assertThat(limiter.tryAcquire("refund-free", NOW + 6_000, 1, 2, 10))
                .isEqualTo(new RateLimiterService.Allowed(0));
        assertThat(limiter.tryAcquire("refund-free", NOW + 29_999, 0, 2, 10))
                .isEqualTo(new RateLimiterService.Rejected(1));
        assertThat(limiter.tryAcquire("refund-free", NOW + 30_000, 4, 2, 10))
                .isEqualTo(new RateLimiterService.Allowed(0));
    }

    @Test
    void retryWaitsForBothBucketsAndClampsClockRegression() {
        assertThat(limiter.tryAcquire("clock", NOW, 10, 1, 10))
                .isEqualTo(new RateLimiterService.Allowed(0));
        assertThat(limiter.tryAcquire("clock", NOW - 200, 1, 1, 10))
                .isEqualTo(new RateLimiterService.Rejected(60_200));
        assertThat(limiter.tryAcquire("clock", NOW + 60_000, 10, 1, 10))
                .isEqualTo(new RateLimiterService.Allowed(0));

        limiter.tryAcquire("both", NOW, 5, 2, 10);
        limiter.tryAcquire("both", NOW, 5, 2, 10);
        assertThat(limiter.tryAcquire("both", NOW, 10, 2, 10))
                .isEqualTo(new RateLimiterService.Rejected(60_000));
    }

    @Test
    void oversizedEstimateLeavesTenantBudgetIntact() {
        assertThat(limiter.tryAcquire("oversized", NOW, 11, 1, 10))
                .isEqualTo(new RateLimiterService.Rejected(RateLimiterService.NO_RETRY));
        assertThat(limiter.tryAcquire("oversized", NOW, 10, 1, 10))
                .isEqualTo(new RateLimiterService.Allowed(0));
        assertThat(limiter.tryAcquire("separate-tenant", NOW, 10, 1, 10))
                .isEqualTo(new RateLimiterService.Allowed(0));
    }

    @Test
    void preservesIntegralCreditsAtMaximumLimits() {
        int limit = Integer.MAX_VALUE;
        assertThat(limiter.tryAcquire("large", NOW, 1, limit, limit))
                .isEqualTo(new RateLimiterService.Allowed(limit - 1L));
        assertThat(limiter.tryAcquire("large", NOW, limit - 1, limit, limit))
                .isEqualTo(new RateLimiterService.Allowed(0));
        assertThat(limiter.tryAcquire("large", NOW, 1, limit, limit))
                .isEqualTo(new RateLimiterService.Rejected(1));
    }

    @Test
    void concurrentRequestsCannotOverspendEitherLimit() throws Exception {
        assertThat(admittedConcurrently("rpm-contention", 7, 300)).isEqualTo(7);
        assertThat(admittedConcurrently("tpm-contention", 30, 43)).isEqualTo(8);
    }

    private long admittedConcurrently(String tenant, int rpm, int tpm) throws Exception {
        var start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<RateLimiterService.Decision>> decisions = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                decisions.add(executor.submit(() -> {
                    start.await();
                    return limiter.tryAcquire(tenant, NOW, 5, rpm, tpm);
                }));
            }
            start.countDown();

            long allowed = 0;
            for (var decision : decisions) {
                if (decision.get(5, TimeUnit.SECONDS) instanceof RateLimiterService.Allowed) {
                    allowed++;
                }
            }
            return allowed;
        }
    }
}
