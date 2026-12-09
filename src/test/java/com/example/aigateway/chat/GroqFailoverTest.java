package com.example.aigateway.chat;

import com.github.tomakehurst.wiremock.WireMockServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "gateway.auth.pro-key=failover-test-client",
        "gateway.auth.pro-rpm=1000",
        "gateway.groq.api-key=failover-test-groq",
        "gateway.gemini.api-key=failover-test-gemini",
        "gateway.gemini.model=gemini-test",
        "gateway.semantic-cache.enabled=false",
        "gateway.routing.enabled=false",
        "resilience4j.circuitbreaker.instances.groq.wait-duration-in-open-state=5m"
})
@AutoConfigureObservability
@Testcontainers(disabledWithoutDocker = true)
class GroqFailoverTest {

    private static final String GROQ_PATH = "/groq/chat/completions";
    private static final String GEMINI_PATH = "/gemini/chat/completions";
    private static final String GEMINI_CHUNK =
            "{\"model\":\"gemini-test\",\"choices\":[{\"delta\":{\"content\":\"Gemini fallback\"}}]}";

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis/redis-stack:latest"))
            .withExposedPorts(6379);

    private static final WireMockServer upstream = new WireMockServer(
            options().dynamicPort().bindAddress("127.0.0.1").http2PlainDisabled(true));
    private static final HttpClient http = HttpClient.newHttpClient();

    @LocalServerPort
    int port;

    @Autowired
    CircuitBreakerRegistry breakers;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        upstream.start();
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("gateway.groq.base-url", () -> upstream.baseUrl() + "/groq");
        registry.add("gateway.gemini.base-url", () -> upstream.baseUrl() + "/gemini");
    }

    @AfterAll
    static void stopUpstream() {
        if (upstream.isRunning()) {
            upstream.stop();
        }
    }

    @Test
    void simpleRequestsFailOverBeforeTheFirstFrameAndSkipGroqOnceTheBreakerOpens() throws Exception {
        upstream.stubFor(post(urlEqualTo(GROQ_PATH))
                .withHeader("Authorization", equalTo("Bearer failover-test-groq"))
                .withRequestBody(matchingJsonPath("$.stream", equalToJson("true")))
                .willReturn(aResponse().withStatus(503).withBody("Groq unavailable")));
        upstream.stubFor(post(urlEqualTo(GEMINI_PATH))
                .withHeader("Authorization", equalTo("Bearer failover-test-gemini"))
                .withRequestBody(matchingJsonPath("$.model", equalTo("gemini-test")))
                .willReturn(aResponse().withStatus(200).withHeader("Content-Type", "text/event-stream")
                        .withBody("data: " + GEMINI_CHUNK + "\n\ndata: [DONE]\n\n")));

        CircuitBreaker groq = breakers.circuitBreaker("groq");
        int tripAfter = groq.getCircuitBreakerConfig().getMinimumNumberOfCalls();
        assertThat(tripAfter).isGreaterThan(1);
        assertThat(groq.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertGeminiStream(sendChat());
        upstream.verify(1, postRequestedFor(urlEqualTo(GROQ_PATH)));
        upstream.verify(1, postRequestedFor(urlEqualTo(GEMINI_PATH)));
        assertThat(groq.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        for (int i = 1; i < tripAfter; i++) {
            assertGeminiStream(sendChat());
        }
        assertThat(groq.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        upstream.verify(tripAfter, postRequestedFor(urlEqualTo(GROQ_PATH)));

        assertGeminiStream(sendChat());
        upstream.verify(tripAfter, postRequestedFor(urlEqualTo(GROQ_PATH)));
        upstream.verify(tripAfter + 1, postRequestedFor(urlEqualTo(GEMINI_PATH)));

        var scrape = http.send(HttpRequest.newBuilder(uri("/actuator/prometheus")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(scrape.statusCode()).isEqualTo(200);
        assertThat(scrape.body().lines()).contains(
                providerMetric("groq", "error", tripAfter),
                providerMetric("gemini", "fallback", tripAfter + 1));
    }

    private HttpResponse<String> sendChat() throws Exception {
        var request = HttpRequest.newBuilder(uri("/v1/chat/completions"))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer failover-test-client")
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"model":"gateway-auto","stream":true,"temperature":0.7,
                         "messages":[{"role":"user","content":"How do I reset my password?"}]}
                        """))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static void assertGeminiStream(HttpResponse<String> response) {
        assertThat(response.statusCode()).as("HTTP response: %s", response.body()).isEqualTo(200);
        assertThat(response.headers().firstValue("X-Gateway-Route")).contains("SIMPLE");
        assertThat(response.headers().firstValue("Content-Type"))
                .hasValueSatisfying(type -> assertThat(type).startsWith("text/event-stream"));
        assertThat(response.body().lines().filter(line -> !line.isBlank()))
                .containsExactly("data:" + GEMINI_CHUNK, "data:[DONE]");
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private static String providerMetric(String provider, String status, int count) {
        return "gateway_provider_requests_total{provider=\"%s\",route=\"simple\",status=\"%s\"} %s.0"
                .formatted(provider, status, count);
    }
}
