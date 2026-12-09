package com.example.aigateway.chat;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.function.Predicate;

@Component
final class GroqProvider implements ChatProvider {

    private final GroqChatClient client;
    private final String defaultModel;

    GroqProvider(GroqChatClient client, @Value("${gateway.groq.model}") String defaultModel) {
        this.client = client;
        this.defaultModel = defaultModel;
    }

    @Override
    public String name() {
        return "groq";
    }

    @Override
    public boolean configured() {
        return client.configured();
    }

    @Override
    public boolean stream(ChatCompletionRequest request, Predicate<String> forward) {
        String model = request.model();
        if (model.equals("gateway-auto") || model.startsWith("gemini-") || model.startsWith("models/gemini-")) {
            model = defaultModel;
        }
        return client.stream(request.withModel(model), forward);
    }
}
