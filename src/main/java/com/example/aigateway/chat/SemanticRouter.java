package com.example.aigateway.chat;

import com.example.aigateway.semantic.OnnxEmbeddingService;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
final class SemanticRouter {

    enum Route { SIMPLE, COMPLEX }

    private static final List<String> SIMPLE_EXAMPLES = List.of(
            "How do I reset my password?",
            "Where do I change the email address on my account?",
            "Summarize this paragraph in one sentence.",
            "Translate this sentence into French.",
            "What are your opening hours?");
    private static final List<String> COMPLEX_EXAMPLES = List.of(
            "Design a distributed service that handles a zone failure; compare queueing policies and justify a rollout plan.",
            "Derive a mathematical proof and explain why each assumption is needed.",
            "Debug a concurrent Java application and analyze its performance and memory tradeoffs.",
            "Design a controlled experiment, address confounding variables, and justify the statistical analysis.",
            "Plan a data migration that supports recovery and compare snapshots with an event log.");

    private final ObjectProvider<OnnxEmbeddingService> embeddingProvider;
    private final boolean enabled;
    private OnnxEmbeddingService embeddings;
    private double[] simpleCentroid;
    private double[] complexCentroid;

    SemanticRouter(ObjectProvider<OnnxEmbeddingService> embeddingProvider,
                   @Value("${gateway.routing.enabled:false}") boolean enabled) {
        this.embeddingProvider = embeddingProvider;
        this.enabled = enabled;
    }

    @PostConstruct
    void initialize() {
        if (enabled) {
            embeddings = embeddingProvider.getObject();
            simpleCentroid = centroid(SIMPLE_EXAMPLES);
            complexCentroid = centroid(COMPLEX_EXAMPLES);
        }
    }

    Route classify(ChatCompletionRequest request) {
        String prompt = request.lastUserPrompt();
        if (!enabled || prompt == null || prompt.isBlank()) {
            return Route.SIMPLE;
        }
        float[] vector = embeddings.embed(prompt);
        return similarity(vector, complexCentroid) > similarity(vector, simpleCentroid)
                ? Route.COMPLEX : Route.SIMPLE;
    }

    private double[] centroid(List<String> examples) {
        var sum = new double[OnnxEmbeddingService.DIMENSIONS];
        for (String example : examples) {
            float[] vector = embeddings.embed(example);
            for (int i = 0; i < sum.length; i++) {
                sum[i] += vector[i];
            }
        }
        double norm = 0;
        for (double component : sum) {
            norm = Math.hypot(norm, component);
        }
        if (!(norm > 0) || !Double.isFinite(norm)) {
            throw new IllegalStateException("Invalid semantic route centroid");
        }
        for (int i = 0; i < sum.length; i++) {
            sum[i] /= norm;
        }
        return sum;
    }

    private static double similarity(float[] vector, double[] centroid) {
        double sum = 0;
        for (int i = 0; i < centroid.length; i++) {
            sum += vector[i] * centroid[i];
        }
        return sum;
    }
}
