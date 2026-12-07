package com.example.aigateway.chat;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ChatCompletionRequest(
        String model, List<Message> messages, Boolean stream, Double temperature) {

    public record Message(String role, JsonNode content) {}
}
