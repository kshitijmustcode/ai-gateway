package com.example.aigateway.chat;

import com.example.aigateway.metrics.GatewayMetricsService;
import com.example.aigateway.semantic.SemanticCacheService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "gateway.auth.pro-key=test-pro",
        "gateway.auth.pro-rpm=1000",
        "gateway.auth.free-key=test-free",
        "gateway.auth.free-rpm=1",
        "gateway.auth.free-tpm=2000",
        "gateway.groq.api-key=upstream-groq",
        "gateway.gemini.api-key=upstream-gemini",
        "gateway.gemini.model=gemini-test",
        "gateway.semantic-cache.enabled=false",
        "gateway.routing.enabled=false"
})
@Testcontainers(disabledWithoutDocker = true)
@AutoConfigureObservability
class ChatPipelineTest {

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis/redis-stack:latest"))
            .withExposedPorts(6379);

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final ConcurrentLinkedQueue<ProviderCall> CALLS = new ConcurrentLinkedQueue<>();
    private static HttpServer upstream;

    @LocalServerPort
    int port;

    @MockitoBean
    SemanticCacheService semanticCache;

    @MockitoBean
    SemanticRouter router;

    @Autowired
    CircuitBreakerRegistry breakers;

    @Autowired
    GroqProvider groq;

    @Autowired
    GatewayMetricsService metrics;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry properties) {
        upstream = startFixture();
        properties.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        properties.add("gateway.groq.base-url", () -> upstreamUrl("groq"));
        properties.add("gateway.gemini.base-url", () -> upstreamUrl("gemini"));
    }

    @AfterAll
    static void stopFixture() {
        if (upstream != null) {
            upstream.stop(0);
        }
    }

    @BeforeEach
    void resetProviders() {
        CALLS.clear();
        breakers.getAllCircuitBreakers().forEach(breaker -> breaker.reset());
        when(router.classify(any())).thenAnswer(invocation -> {
            ChatCompletionRequest request = invocation.getArgument(0);
            return request.lastUserPrompt().startsWith("complex")
                    ? SemanticRouter.Route.COMPLEX : SemanticRouter.Route.SIMPLE;
        });
    }

    @Test
    void authAndQuotaRunBeforeTheCacheEvenForHits() throws Exception {
        when(semanticCache.find(eq("free"), anyString(), eq("prewarmed")))
                .thenReturn(Optional.of(new SemanticCacheService.CacheHit(
                        "{\"model\":\"cached-model\",\"text\":\"Cached answer\"}", 1.0)));
        assertThat(send(null, "prewarmed", 0.3, "").statusCode()).isEqualTo(401);
        assertThat(send("invalid", "prewarmed", 0.3, "").statusCode()).isEqualTo(401);

        var hit = send("test-free", "prewarmed", 0.3, "");
        assertThat(hit.statusCode()).isEqualTo(200);
        assertThat(hit.headers().firstValue("X-Cache")).contains("HIT");
        assertThat(hit.body()).contains("Cached answer", "\"object\":\"chat.completion.chunk\"", "data:[DONE]");

        var limited = send("test-free", "prewarmed", 0.3, "");
        assertThat(limited.statusCode()).isEqualTo(429);
        assertThat(limited.headers().firstValue("X-Rate-Limit-Source")).contains("gateway");
        assertThat(limited.headers().firstValue("Retry-After").map(Long::parseLong)).hasValueSatisfying(seconds ->
                assertThat(seconds).isBetween(1L, 60L));
        verify(semanticCache).find(eq("free"), anyString(), eq("prewarmed"));
        assertThat(CALLS).isEmpty();

        assertThat(send("test-pro", "independent", 0.8, "").statusCode()).isEqualTo(200);
        assertThat(scrapeMetrics())
                .contains("gateway_ttft_seconds_bucket", "gateway_ttft_seconds_count{source=\"cache\"} 1")
                .containsPattern("gateway_ttft_seconds_count\\{source=\"upstream\"} [1-9]")
                .containsPattern("gateway_cache_requests_total\\{result=\"hit\"} [1-9]")
                .containsPattern("gateway_cache_requests_total\\{result=\"bypass\"} [1-9]")
                .contains("gateway_rate_limit_rejections_total{tenant=\"free\"} 1");
    }

    @Test
    void savesCompletedTextAndReplaysACacheHitWithinTheSameContext() throws Exception {
        var stored = new AtomicReference<String>();
        var context = new AtomicReference<String>();
        var saved = new CountDownLatch(1);
        when(semanticCache.put(eq("pro"), anyString(), eq("cache prompt"), anyString()))
                .thenAnswer(invocation -> {
                    context.set(invocation.getArgument(1));
                    stored.set(invocation.getArgument(3));
                    saved.countDown();
                    return true;
                });
        when(semanticCache.find(eq("pro"), anyString(), eq("cache prompt")))
                .thenAnswer(invocation -> invocation.getArgument(1).equals(context.get())
                        ? Optional.of(new SemanticCacheService.CacheHit(stored.get(), 1.0))
                        : Optional.empty());

        var miss = send("test-pro", "cache prompt", 0.3, "Support instructions");
        assertThat(miss.statusCode()).isEqualTo(200);
        assertThat(miss.headers().firstValue("X-Cache")).contains("MISS");
        assertThat(miss.body()).contains("data:[DONE]");
        assertThat(saved.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(JSON.readTree(stored.get()).path("text").asText()).isEqualTo("Hello world");

        var hit = send("test-pro", "cache prompt", 0.3, "Support instructions");
        assertThat(hit.headers().firstValue("X-Cache")).contains("HIT");
        assertThat(hit.body()).contains("Hello world", "data:[DONE]");
        assertThat(CALLS).hasSize(1);
        assertThat(scrapeMetrics()).containsPattern("gateway_cache_requests_total\\{result=\"miss\"} [1-9]");

        var changed = send("test-pro", "cache prompt", 0.3, "Different instructions");
        assertThat(changed.headers().firstValue("X-Cache")).contains("MISS");
        var hot = send("test-pro", "uncached temperature", 0.4, "");
        assertThat(hot.headers().firstValue("X-Cache")).isEmpty();
        verify(semanticCache, never()).find(anyString(), anyString(), eq("uncached temperature"));
    }

    @Test
    void routesComplexPromptsToGeminiAndFailsOverBeforeFirstFrame() throws Exception {
        var routed = send("test-pro", "complex success", 0.7, "");
        assertThat(routed.headers().firstValue("X-Gateway-Route")).contains("COMPLEX");
        assertThat(routed.body()).contains("gemini-test", "data:[DONE]");

        var fallback = send("test-pro", "complex overload", 0.7, "");
        assertThat(fallback.statusCode()).isEqualTo(200);
        assertThat(fallback.body()).contains("groq-fixture", "data:[DONE]");
        assertThat(providersFor("complex overload")).containsExactly("gemini", "groq");
        assertThat(breakers.circuitBreaker("gemini").getMetrics().getNumberOfFailedCalls()).isEqualTo(1);

        breakers.circuitBreaker("gemini").transitionToOpenState();
        assertThat(send("test-pro", "complex open circuit", 0.7, "").statusCode()).isEqualTo(200);
        assertThat(providersFor("complex open circuit")).containsExactly("groq");
        assertThat(scrapeMetrics())
                .containsPattern("gateway_provider_requests_total\\{provider=\"gemini\",route=\"complex\",status=\"success\"} [1-9]")
                .containsPattern("gateway_provider_requests_total\\{provider=\"gemini\",route=\"complex\",status=\"error\"} [1-9]")
                .containsPattern("gateway_provider_requests_total\\{provider=\"groq\",route=\"complex\",status=\"fallback\"} [1-9]");
    }

    @Test
    void partialStreamCannotFailOverOrPopulateCache() throws Exception {
        var partial = send("test-pro", "complex partial", 0.3, "");
        assertThat(partial.statusCode()).isEqualTo(200);
        assertThat(partial.body()).contains("Hello").doesNotContain("data:[DONE]");
        assertThat(providersFor("complex partial")).containsExactly("gemini");
        verify(semanticCache, never()).put(anyString(), anyString(), eq("complex partial"), anyString());
    }

    @Test
    void upstream429StaysDistinctAndInvalidRequestsAreNotRetried() throws Exception {
        var rejected = send("test-pro", "complex provider rate", 0.7, "");
        assertThat(rejected.statusCode()).isEqualTo(429);
        assertThat(rejected.headers().firstValue("X-Rate-Limit-Source")).isEmpty();
        assertThat(providersFor("complex provider rate")).containsExactly("gemini", "groq");

        assertThat(send("test-pro", "complex invalid", 0.7, "").statusCode()).isEqualTo(400);
        assertThat(providersFor("complex invalid")).containsExactly("gemini");
    }

    @Test
    void aMissingGeminiKeyFallsBackToGroq() {
        var gemini = new GeminiProvider(RestClient.builder(), upstreamUrl("gemini"), "", "unused");
        var chain = new ProviderChain(groq, gemini, CircuitBreakerRegistry.ofDefaults(), metrics);
        var request = new ChatCompletionRequest("gateway-auto", List.of(
                new ChatCompletionRequest.Message("user", JSON.valueToTree("complex without key"))), true, 0.7);
        var chunks = new ArrayList<String>();
        assertThat(chain.stream(SemanticRouter.Route.COMPLEX, request, chunks::add, () -> !chunks.isEmpty())).isTrue();
        assertThat(chunks.getLast()).isEqualTo("[DONE]");
        assertThat(providersFor("complex without key")).containsExactly("groq");
        assertThat(CALLS.peek().model()).isEqualTo("openai/gpt-oss-120b");
    }

    private String scrapeMetrics() throws Exception {
        var uri = URI.create("http://127.0.0.1:" + port + "/actuator/prometheus");
        var response = HTTP.send(HttpRequest.newBuilder(uri).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return response.body();
    }

    private HttpResponse<String> send(String key, String prompt, double temperature, String history) throws Exception {
        var messages = new ArrayList<Map<String, String>>();
        if (!history.isEmpty()) {
            messages.add(Map.of("role", "system", "content", history));
        }
        messages.add(Map.of("role", "user", "content", prompt));
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream")
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(Map.of(
                        "model", "gateway-auto", "messages", messages, "stream", true, "temperature", temperature))));
        if (key != null) {
            request.header("Authorization", "Bearer " + key);
        }
        return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static List<String> providersFor(String prompt) {
        return CALLS.stream().filter(call -> prompt.equals(call.prompt())).map(ProviderCall::provider).toList();
    }

    private static HttpServer startFixture() {
        try {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/groq/chat/completions", exchange -> respond(exchange, "groq"));
            server.createContext("/gemini/chat/completions", exchange -> respond(exchange, "gemini"));
            server.start();
            return server;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static String upstreamUrl(String provider) {
        return "http://127.0.0.1:" + upstream.getAddress().getPort() + "/" + provider;
    }

    private static void respond(HttpExchange exchange, String provider) throws IOException {
        try (exchange) {
            if (!("Bearer upstream-" + provider).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                exchange.sendResponseHeaders(401, -1);
                return;
            }
            JsonNode request = JSON.readTree(exchange.getRequestBody());
            var messages = request.path("messages");
            String prompt = messages.get(messages.size() - 1).path("content").asText();
            CALLS.add(new ProviderCall(provider, prompt, request.path("model").asText()));
            if ("complex provider rate".equals(prompt)) {
                exchange.sendResponseHeaders(429, -1);
                return;
            }
            if ("gemini".equals(provider) && "complex overload".equals(prompt)) {
                exchange.sendResponseHeaders(503, -1);
                return;
            }
            if ("complex invalid".equals(prompt)) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }

            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            String model = "gemini".equals(provider) ? request.path("model").asText() : "groq-fixture";
            var stream = exchange.getResponseBody();
            stream.write(("data: {\"model\":\"" + model
                    + "\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello\"}}]}\n\n").getBytes(UTF_8));
            stream.flush();
            if (!"complex partial".equals(prompt)) {
                stream.write(("""
                        data: {"choices":[{"index":0,"delta":{"content":" world"}}]}

                        data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

                        data: [DONE]

                        """).getBytes(UTF_8));
            }
        }
    }

    private record ProviderCall(String provider, String prompt, String model) {}
}
