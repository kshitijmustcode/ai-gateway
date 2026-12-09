package com.example.aigateway.chat;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ChatCompletionRequest(
        String model, List<Message> messages, Boolean stream, Double temperature) {

    ChatCompletionRequest withModel(String providerModel) {
        return new ChatCompletionRequest(providerModel, messages, stream, temperature);
    }

    String lastUserPrompt() {
        var last = messages.getLast();
        return "user".equals(last.role()) && last.content() != null && last.content().isTextual()
                ? last.content().textValue() : null;
    }

    public record Message(String role, JsonNode content) {}
}
