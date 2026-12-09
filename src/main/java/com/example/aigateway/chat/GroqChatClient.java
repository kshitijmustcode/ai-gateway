package com.example.aigateway.chat;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
final class GroqChatClient extends OpenAiSseClient {

    GroqChatClient(RestClient.Builder builder,
                   @Value("${gateway.groq.base-url}") String baseUrl,
                   @Value("${gateway.groq.api-key}") String apiKey) {
        super(builder, baseUrl, apiKey);
    }
}
