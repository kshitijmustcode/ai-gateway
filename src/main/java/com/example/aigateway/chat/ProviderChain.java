package com.example.aigateway.chat;

import com.example.aigateway.metrics.GatewayMetricsService;
import com.example.aigateway.metrics.GatewayMetricsService.ProviderStatus;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

@Component
final class ProviderChain {

    private final GroqProvider groq;
    private final GeminiProvider gemini;
    private final CircuitBreakerRegistry breakers;
    private final GatewayMetricsService metrics;

    ProviderChain(GroqProvider groq, GeminiProvider gemini, CircuitBreakerRegistry breakers, GatewayMetricsService metrics) {
        this.groq = groq;
        this.gemini = gemini;
        this.breakers = breakers;
        this.metrics = metrics;
        for (var route : SemanticRouter.Route.values()) {
            metrics.registerProviderRoute(groq.name(), route.name().toLowerCase(Locale.ROOT));
            metrics.registerProviderRoute(gemini.name(), route.name().toLowerCase(Locale.ROOT));
        }
    }

    boolean stream(SemanticRouter.Route route, ChatCompletionRequest request,
                   Predicate<String> forward, BooleanSupplier downstreamStarted) {
        List<ChatProvider> candidates = route == SemanticRouter.Route.COMPLEX
                ? List.of(gemini, groq) : List.of(groq, gemini);
        ResponseStatusException lastFailure = new ResponseStatusException(
                HttpStatus.SERVICE_UNAVAILABLE, "No upstream provider available");

        String routeTag = route.name().toLowerCase(Locale.ROOT);
        for (ChatProvider provider : candidates) {
            if (Thread.currentThread().isInterrupted()) {
                return false;
            }
            if (!provider.configured()) {
                continue;
            }
            var breaker = breakers.circuitBreaker(provider.name());
            if (!breaker.tryAcquirePermission()) {
                continue;
            }

            long start = System.nanoTime();
            ResponseStatusException failure;
            try {
                if (!provider.stream(request, forward)) {
                    breaker.releasePermission();
                    return false;
                }
                breaker.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                metrics.providerRequest(provider.name(), routeTag,
                        provider == candidates.getFirst() ? ProviderStatus.SUCCESS : ProviderStatus.FALLBACK);
                return true;
            } catch (ResponseStatusException upstreamFailure) {
                failure = upstreamFailure;
            } catch (RestClientException transportFailure) {
                failure = new ResponseStatusException(HttpStatus.BAD_GATEWAY,
                        "Upstream stream failed", transportFailure);
            } catch (RuntimeException unexpectedFailure) {
                breaker.releasePermission();
                metrics.providerRequest(provider.name(), routeTag, ProviderStatus.ERROR);
                throw unexpectedFailure;
            }

            if (Thread.currentThread().isInterrupted()) {
                breaker.releasePermission();
                return false;
            }
            metrics.providerRequest(provider.name(), routeTag, ProviderStatus.ERROR);
            boolean retryable = failure.getStatusCode().is5xxServerError()
                    || failure.getStatusCode().value() == 429;
            if (!retryable) {
                breaker.releasePermission();
                throw failure;
            }
            breaker.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, failure);
            if (downstreamStarted.getAsBoolean()) {
                throw failure;
            }
            lastFailure = failure;
        }
        throw lastFailure;
    }
}
