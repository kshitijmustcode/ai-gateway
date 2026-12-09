package com.example.aigateway.chat;

import com.example.aigateway.auth.TenantContext;
import com.example.aigateway.semantic.SemanticCacheService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;

@Component
final class ChatCache {

    private static final Logger log = LoggerFactory.getLogger(ChatCache.class);
    private static final int MAX_ANSWER_CHARS = 64 * 1024;
    private static final double MAX_TEMPERATURE = 0.3;

    private final SemanticCacheService cache;
    private final ObjectMapper json;

    ChatCache(ObjectProvider<SemanticCacheService> cacheProvider, ObjectMapper json) {
        this.cache = cacheProvider.getIfAvailable();
        this.json = json;
    }

    Optional<Entry> candidate(TenantContext tenant, ChatCompletionRequest request) {
        String prompt = request.lastUserPrompt();
        if (cache == null || request.temperature() == null || request.temperature() > MAX_TEMPERATURE
                || prompt == null || prompt.isBlank()) {
            return Optional.empty();
        }
        var context = new CacheScope(request.model(), request.temperature(),
                request.messages().subList(0, request.messages().size() - 1));
        return Optional.of(new Entry(tenant.tenantId(), "chat-v1:" + encode(context), prompt));
    }

    Optional<Answer> find(Entry entry) {
        try {
            var hit = cache.find(entry.tenantId(), entry.context(), entry.prompt());
            if (hit.isPresent()) {
                var answer = json.readValue(hit.get().response(), Answer.class);
                if (answer != null && answer.text() != null && !answer.text().isBlank()
                        && answer.model() != null && !answer.model().isBlank()) {
                    return Optional.of(answer);
                }
            }
        } catch (JsonProcessingException | RuntimeException failure) {
            log.debug("Semantic cache lookup failed ({})", failure.getClass().getSimpleName());
        }
        return Optional.empty();
    }

    void save(Entry entry, Answer answer) {
        try {
            cache.put(entry.tenantId(), entry.context(), entry.prompt(), encode(answer));
        } catch (RuntimeException failure) {
            log.debug("Semantic cache write failed ({})", failure.getClass().getSimpleName());
        }
    }

    String encode(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Unable to encode gateway JSON", failure);
        }
    }

    final class Capture {

        private final StringBuilder text = new StringBuilder();
        private String model;
        private boolean cacheable = true;
        private boolean stopped;

        Capture(String model) {
            this.model = model;
        }

        void accept(String data) {
            if (!cacheable || OpenAiSseClient.DONE.equals(data)) {
                return;
            }
            try {
                var chunk = json.readTree(data);
                if (chunk == null || chunk.hasNonNull("error") || !chunk.path("choices").isArray()) {
                    cacheable = false;
                    return;
                }
                var choices = chunk.path("choices");
                if (choices.isEmpty()) {
                    return; // Usage or other choice-free metadata.
                }
                var choice = choices.get(0);
                var delta = choice.path("delta");
                if (choices.size() != 1 || choice.path("index").asInt(0) != 0
                        || delta.hasNonNull("tool_calls") || delta.hasNonNull("function_call")
                        || delta.hasNonNull("refusal") || delta.hasNonNull("audio")) {
                    cacheable = false;
                    return;
                }
                model = chunk.path("model").asText(model);
                if (choice.hasNonNull("finish_reason")) {
                    stopped = "stop".equals(choice.path("finish_reason").asText());
                    cacheable = stopped;
                }
                JsonNode content = delta.path("content");
                if (content.isTextual()) {
                    String part = content.textValue();
                    if (part.length() <= MAX_ANSWER_CHARS - text.length()) {
                        text.append(part);
                    } else {
                        cacheable = false;
                    }
                }
            } catch (JsonProcessingException failure) {
                cacheable = false;
            }
        }

        Optional<Answer> answer() {
            return cacheable && stopped && !text.isEmpty() && !text.toString().isBlank()
                    ? Optional.of(new Answer(model, text.toString())) : Optional.empty();
        }
    }

    record Entry(String tenantId, String context, String prompt) {}
    record Answer(String model, String text) {}

    private record CacheScope(String model, double temperature, List<ChatCompletionRequest.Message> history) {}
}
