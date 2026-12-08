package com.example.aigateway.semantic;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Testcontainers(disabledWithoutDocker = true)
class SemanticCacheServiceTest {

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis/redis-stack:latest"))
            .withExposedPorts(6379);

    private static LettuceConnectionFactory connection;
    private static StringRedisTemplate template;

    @BeforeAll
    static void connect() {
        connection = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        connection.afterPropertiesSet();
        template = new StringRedisTemplate(connection);
    }

    @AfterAll
    static void disconnect() {
        if (connection != null) {
            connection.destroy();
        }
    }

    @Test
    void searchesBySimilarityWithinTenantAndContext() {
        var embeddings = mock(OnnxEmbeddingService.class);
        when(embeddings.embedForCache("original")).thenReturn(Optional.of(vector(1.0)));
        when(embeddings.embedForCache("above threshold")).thenReturn(Optional.of(vector(0.921)));
        when(embeddings.embedForCache("below threshold")).thenReturn(Optional.of(vector(0.919)));
        var cache = startedCache(embeddings);
        cache.createIndex(); // Two instances may initialize the same shared index.

        assertThat(cache.find("team-a", "model-a", "above threshold")).isEmpty();
        assertThat(cache.put("team-a", "model-a", "original", "Réponse")).isTrue();
        var hit = cache.find("team-a", "model-a", "above threshold").orElseThrow();
        assertThat(hit.response()).isEqualTo("Réponse");
        assertThat(hit.similarity()).isCloseTo(0.921, within(0.00001));
        assertThat(cache.find("team-a", "model-a", "below threshold")).isEmpty();
        assertThat(cache.find("team-b", "model-a", "above threshold")).isEmpty();
        assertThat(cache.find("team-a", "model-b", "above threshold")).isEmpty();
    }

    @Test
    void setsEntryTtlAndUpdatesTheSamePrompt() {
        var embeddings = mock(OnnxEmbeddingService.class);
        when(embeddings.embedForCache("ttl prompt")).thenReturn(Optional.of(vector(1.0)));
        var cache = startedCache(embeddings);
        cache.put("ttl-tenant", "context", "ttl prompt", "first");
        cache.put("ttl-tenant", "context", "ttl prompt", "updated");

        var hit = cache.find("ttl-tenant", "context", "ttl prompt").orElseThrow();
        assertThat(hit.response()).isEqualTo("updated");
        var keys = template.keys("gateway:semantic-cache:minilm-l6-v2:v1:*");
        assertThat(keys).isNotNull();
        assertThat(keys).anySatisfy(key -> {
            assertThat(template.opsForHash().get(key, "response")).isEqualTo("updated");
            assertThat(template.getExpire(key)).isBetween(3_595L, 3_600L);
        });
    }

    @Test
    void realModelProducesNormalizedEmbeddingsAndFindsAParaphrase() {
        var modelDir = Path.of("models", "all-MiniLM-L6-v2");
        assumeTrue(Files.isRegularFile(modelDir.resolve("model.onnx"))
                && Files.isRegularFile(modelDir.resolve("tokenizer.json")), "Local MiniLM files are required");
        try (var context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
                    "gateway.semantic-cache.enabled", "true",
                    "gateway.semantic-cache.model-dir", modelDir.toString())));
            context.registerBean(StringRedisTemplate.class, () -> template);
            context.register(OnnxEmbeddingService.class, SemanticCacheService.class);
            context.refresh();

            var embeddings = context.getBean(OnnxEmbeddingService.class);
            var cache = context.getBean(SemanticCacheService.class);
            String original = "How do I reset my password?";
            var embedding = embeddings.embed(original);
            assertThat(embedding).hasSize(384);
            double squaredNorm = 0;
            for (float value : embedding) {
                squaredNorm += (double) value * value;
            }
            assertThat(squaredNorm).isCloseTo(1.0, within(0.000001));

            cache.put("account", "help-center", original, "Go to account settings.");
            assertThat(cache.find("account", "help-center", "How can I reset my password?"))
                    .hasValueSatisfying(hit -> assertThat(hit.response()).isEqualTo("Go to account settings."));
            assertThat(cache.find("account", "help-center", "How far away is the moon?")).isEmpty();
            String longPrompt = "reset password ".repeat(300);
            assertThat(embeddings.embed(longPrompt)).hasSize(384);
            assertThat(cache.put("account", "help-center", longPrompt, "ignored")).isFalse();
            assertThat(cache.find("account", "help-center", longPrompt)).isEmpty();
        }
    }

    private static SemanticCacheService startedCache(OnnxEmbeddingService embeddings) {
        var cache = new SemanticCacheService(template, embeddings);
        cache.createIndex();
        return cache;
    }

    private static float[] vector(double similarity) {
        var vector = new float[384];
        vector[0] = (float) similarity;
        vector[1] = (float) Math.sqrt(1 - similarity * similarity);
        return vector;
    }
}
