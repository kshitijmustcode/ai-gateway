package com.example.aigateway.semantic;

import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.CommandOutput;
import io.lettuce.core.output.NestedMultiOutput;
import io.lettuce.core.output.StatusOutput;
import jakarta.annotation.PostConstruct;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.connection.lettuce.LettuceConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;

@Service
@ConditionalOnProperty(name = "gateway.semantic-cache.enabled", havingValue = "true")
public class SemanticCacheService {

    private static final String ENTRY_PREFIX = "gateway:semantic-cache:minilm-l6-v2:v1:";
    private static final String INDEX = ENTRY_PREFIX + "index";
    private static final double MAX_COSINE_DISTANCE = 0.08;
    private static final byte[] STORE_ENTRY = bytes("""
            redis.call('HSET', KEYS[1], 'scope', ARGV[1], 'embedding', ARGV[2], 'response', ARGV[3])
            return redis.call('EXPIRE', KEYS[1], 3600)
            """);

    private final StringRedisTemplate redis;
    private final OnnxEmbeddingService embeddings;

    public SemanticCacheService(StringRedisTemplate redis, OnnxEmbeddingService embeddings) {
        this.redis = redis;
        this.embeddings = embeddings;
    }

    @PostConstruct
    void createIndex() {
        try {
            executeSearch("FT.CREATE", new StatusOutput<>(StringCodec.UTF8),
                    bytes(INDEX), bytes("ON"), bytes("HASH"), bytes("PREFIX"), bytes("1"), bytes(ENTRY_PREFIX),
                    bytes("SCHEMA"), bytes("scope"), bytes("TAG"), bytes("embedding"), bytes("VECTOR"), bytes("HNSW"),
                    bytes("6"), bytes("TYPE"), bytes("FLOAT32"), bytes("DIM"),
                    bytes(Integer.toString(OnnxEmbeddingService.DIMENSIONS)), bytes("DISTANCE_METRIC"), bytes("COSINE"));
        } catch (DataAccessException failure) {
            if (!(failure.getMostSpecificCause() instanceof RedisCommandExecutionException cause)
                    || !"Index already exists".equals(cause.getMessage())) {
                throw failure;
            }
        }
    }

    /** Searches only entries with the same tenant and response-affecting request context. */
    public Optional<CacheHit> find(String tenantId, String requestContext, String prompt) {
        String scope = scopeId(tenantId, requestContext);
        return embeddings.embedForCache(prompt).flatMap(embedding -> findNearest(scope, embedding));
    }

    /** Stores a completed response for one hour. Returns false when the prompt is not cacheable. */
    public boolean put(String tenantId, String requestContext, String prompt, String response) {
        String scope = scopeId(tenantId, requestContext);
        Objects.requireNonNull(response, "response");
        var embedding = embeddings.embedForCache(prompt);
        if (embedding.isEmpty()) {
            return false;
        }
        byte[] key = bytes(ENTRY_PREFIX + scope + ":" + sha256(prompt));
        redis.execute((RedisCallback<Long>) connection -> connection.scriptingCommands().eval(
                STORE_ENTRY, ReturnType.INTEGER, 1, key, bytes(scope), vectorBytes(embedding.get()), bytes(response)));
        return true;
    }

    private Optional<CacheHit> findNearest(String scope, float[] embedding) {
        byte[] query = bytes("(@scope:{" + scope + "})=>[KNN 1 @embedding $vector AS distance]");
        Object result = executeSearch("FT.SEARCH", new NestedMultiOutput<>(StringCodec.UTF8),
                bytes(INDEX), query, bytes("PARAMS"), bytes("2"), bytes("vector"), vectorBytes(embedding),
                bytes("RETURN"), bytes("2"), bytes("response"), bytes("distance"),
                bytes("LIMIT"), bytes("0"), bytes("1"), bytes("DIALECT"), bytes("2"));
        List<?> fields = searchFields(result);
        if (!(field(fields, "response") instanceof String response)
                || !(field(fields, "distance") instanceof String score)) {
            return Optional.empty();
        }
        double distance = Double.parseDouble(score);
        if (!Double.isFinite(distance) || distance >= MAX_COSINE_DISTANCE) {
            return Optional.empty();
        }
        return Optional.of(new CacheHit(response, Math.min(1.0, 1.0 - distance)));
    }

    private Object executeSearch(String command, CommandOutput<?, ?, ?> output, byte[]... args) {
        // The template callback can expose a RedisConnection proxy without Lettuce's custom command API.
        try (var connection = Objects.requireNonNull(redis.getConnectionFactory()).getConnection()) {
            if (connection instanceof LettuceConnection lettuce) {
                return lettuce.execute(command, output, args);
            }
            throw new IllegalStateException("Semantic cache requires a Lettuce Redis Stack connection");
        }
    }

    private static List<?> searchFields(Object reply) {
        if (reply instanceof List<?> result) {
            // RESP2: [count, document ID, fields]. RESP3 maps arrive as alternating keys and values.
            if (result.size() >= 3 && result.getFirst() instanceof Long && result.get(2) instanceof List<?> fields) {
                return fields;
            }
            if (field(result, "results") instanceof List<?> documents && !documents.isEmpty()
                    && documents.getFirst() instanceof List<?> document
                    && field(document, "extra_attributes") instanceof List<?> fields) {
                return fields;
            }
        }
        return List.of();
    }

    private static Object field(List<?> fields, String name) {
        for (int i = 0; i + 1 < fields.size(); i += 2) {
            if (name.equals(fields.get(i))) {
                return fields.get(i + 1);
            }
        }
        return null;
    }

    private static String scopeId(String tenantId, String requestContext) {
        if (tenantId == null || tenantId.isBlank() || requestContext == null || requestContext.isBlank()) {
            throw new IllegalArgumentException("tenantId and requestContext are required");
        }
        return sha256(tenantId) + sha256(requestContext);
    }

    private static String sha256(String input) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes(input)));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    private static byte[] vectorBytes(float[] vector) {
        var buffer = ByteBuffer.allocate(vector.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        buffer.asFloatBuffer().put(vector);
        return buffer.array();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(UTF_8);
    }

    public record CacheHit(String response, double similarity) {}
}
