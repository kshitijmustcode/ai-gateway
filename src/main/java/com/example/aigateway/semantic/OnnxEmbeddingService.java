package com.example.aigateway.semantic;

import ai.djl.huggingface.tokenizers.Encoding;
import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer;
import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import ai.onnxruntime.TensorInfo;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.LongBuffer;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

@Service
@ConditionalOnExpression("${gateway.semantic-cache.enabled:false} || ${gateway.routing.enabled:false}")
public class OnnxEmbeddingService {

    public static final int DIMENSIONS = 384;
    private static final int MAX_SEQUENCE_LENGTH = 256;
    private static final String OUTPUT = "last_hidden_state";
    private static final Set<String> INPUTS = Set.of("input_ids", "attention_mask", "token_type_ids");

    private final Path modelDirectory;
    private OrtEnvironment environment;
    private OrtSession session;
    private HuggingFaceTokenizer tokenizer;

    public OnnxEmbeddingService(@Value("${gateway.semantic-cache.model-dir}") Path modelDirectory) {
        this.modelDirectory = modelDirectory;
    }

    @PostConstruct
    void initialize() throws IOException, OrtException {
        tokenizer = HuggingFaceTokenizer.builder()
                .optTokenizerPath(modelDirectory.resolve("tokenizer.json"))
                .optPadding(false)
                .optTruncation(true)
                .optMaxLength(MAX_SEQUENCE_LENGTH)
                .build();
        try (var options = new OrtSession.SessionOptions()) {
            environment = OrtEnvironment.getEnvironment();
            session = environment.createSession(modelDirectory.resolve("model.onnx").toString(), options);
            var output = session.getOutputInfo().get(OUTPUT);
            if (!session.getInputNames().equals(INPUTS) || output == null
                    || !(output.getInfo() instanceof TensorInfo info)
                    || info.getShape().length != 3 || info.getShape()[2] != DIMENSIONS) {
                throw new IllegalStateException("Expected the all-MiniLM-L6-v2 ONNX encoder");
            }
        } catch (RuntimeException | OrtException | LinkageError failure) {
            try {
                close();
            } catch (RuntimeException | OrtException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    public float[] embed(String text) {
        return infer(tokenizer.encode(Objects.requireNonNull(text, "text")));
    }

    Optional<float[]> embedForCache(String prompt) {
        if (prompt.isBlank()) {
            return Optional.empty();
        }
        var encoding = tokenizer.encode(prompt);
        // A shared prefix alone must not make two truncated prompts cache equivalents.
        if (encoding.getIds().length >= MAX_SEQUENCE_LENGTH) {
            return Optional.empty();
        }
        return Optional.of(infer(encoding));
    }

    private float[] infer(Encoding encoding) {
        long[] mask = encoding.getAttentionMask();
        long[] shape = {1, mask.length};
        try (var input = OnnxTensor.createTensor(environment, LongBuffer.wrap(encoding.getIds()), shape);
             var attention = OnnxTensor.createTensor(environment, LongBuffer.wrap(mask), shape);
             var types = OnnxTensor.createTensor(environment, LongBuffer.wrap(encoding.getTypeIds()), shape);
             var result = session.run(Map.of(
                     "input_ids", input, "attention_mask", attention, "token_type_ids", types), Set.of(OUTPUT))) {
            return meanPoolAndNormalize(((float[][][]) result.get(0).getValue())[0], mask);
        } catch (OrtException failure) {
            throw new IllegalStateException("MiniLM embedding failed", failure);
        }
    }

    private static float[] meanPoolAndNormalize(float[][] tokenVectors, long[] mask) {
        var pooled = new double[DIMENSIONS];
        int tokenCount = 0;
        for (int token = 0; token < mask.length; token++) {
            if (mask[token] != 0) {
                tokenCount++;
                for (int dimension = 0; dimension < DIMENSIONS; dimension++) {
                    pooled[dimension] += tokenVectors[token][dimension];
                }
            }
        }
        double squaredNorm = 0;
        for (int dimension = 0; dimension < DIMENSIONS; dimension++) {
            pooled[dimension] /= tokenCount;
            squaredNorm += pooled[dimension] * pooled[dimension];
        }
        if (!(squaredNorm > 0) || !Double.isFinite(squaredNorm)) {
            throw new IllegalStateException("MiniLM returned an invalid embedding");
        }

        double norm = Math.sqrt(squaredNorm);
        var normalized = new float[DIMENSIONS];
        for (int dimension = 0; dimension < DIMENSIONS; dimension++) {
            normalized[dimension] = (float) (pooled[dimension] / norm);
        }
        return normalized;
    }

    @PreDestroy
    void close() throws OrtException {
        try {
            if (session != null) {
                session.close();
            }
        } finally {
            tokenizer.close();
        }
    }
}
