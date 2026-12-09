package com.example.aigateway.chat;

import com.example.aigateway.semantic.OnnxEmbeddingService;
import com.fasterxml.jackson.databind.node.TextNode;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class SemanticRouterTest {

    @Test
    void buildsCentroidsAtStartupAndRoutesWithLocalMiniLm() {
        var directory = Path.of("models", "all-MiniLM-L6-v2");
        assumeTrue(Files.isRegularFile(directory.resolve("model.onnx"))
                && Files.isRegularFile(directory.resolve("tokenizer.json")), "Local MiniLM files are required");

        try (var context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
                    "gateway.routing.enabled", "true",
                    "gateway.semantic-cache.enabled", "false",
                    "gateway.semantic-cache.model-dir", directory.toString())));
            context.register(OnnxEmbeddingService.class, SemanticRouter.class);
            context.refresh();

            var router = context.getBean(SemanticRouter.class);
            assertThat(router.classify(request("How can I reset my account password?")))
                    .isEqualTo(SemanticRouter.Route.SIMPLE);
            assertThat(router.classify(request("Design overload protection for a checkout service across three zones. "
                    + "Compare two queueing policies and justify a rollout and recovery plan.")))
                    .isEqualTo(SemanticRouter.Route.COMPLEX);
        }
    }

    private static ChatCompletionRequest request(String prompt) {
        return new ChatCompletionRequest("gateway-auto",
                List.of(new ChatCompletionRequest.Message("user", TextNode.valueOf(prompt))), true, 0.7);
    }
}
