package com.example.aigateway.chat;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.function.Predicate;

@Component
final class GeminiProvider implements ChatProvider {

    private final OpenAiSseClient client;
    private final String model;

    GeminiProvider(RestClient.Builder builder,
                   @Value("${gateway.gemini.base-url}") String baseUrl,
                   @Value("${gateway.gemini.api-key}") String apiKey,
                   @Value("${gateway.gemini.model}") String model) {
        this.client = new OpenAiSseClient(builder, baseUrl, apiKey);
        this.model = model;
    }

    @Override
    public String name() {
        return "gemini";
    }

    @Override
    public boolean configured() {
        return client.configured();
    }

    @Override
    public boolean stream(ChatCompletionRequest request, Predicate<String> forward) {
        return client.stream(request.withModel(model), forward);
    }
}
