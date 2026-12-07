package com.example.aigateway.chat;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.function.Predicate;

import static java.nio.charset.StandardCharsets.UTF_8;

@Component
final class GroqChatClient {

    static final String DONE = "[DONE]";

    private final RestClient client;
    private final String apiKey;

    GroqChatClient(RestClient.Builder builder,
                   @Value("${gateway.groq.base-url}") String baseUrl,
                   @Value("${gateway.groq.api-key}") String apiKey) {
        var httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
        var requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(Duration.ofSeconds(30));
        this.client = builder.baseUrl(baseUrl).requestFactory(requestFactory).build();
        this.apiKey = apiKey;
    }

    void requireConfiguration() {
        if (apiKey.isBlank()) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Groq API key is not configured");
        }
    }

    void stream(ChatCompletionRequest request, Predicate<String> forward) {
        client.post()
                .uri("/chat/completions")
                .headers(headers -> headers.setBearerAuth(apiKey))
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .body(request)
                .exchange((sentRequest, response) -> {
                    // Close the body before exchange closes the response so it cannot drain an abandoned stream.
                    try (var body = response.getBody()) {
                        var status = response.getStatusCode();
                        if (!status.is2xxSuccessful()) {
                            throw new ResponseStatusException(
                                    status.is4xxClientError() && status.value() != 401 && status.value() != 403
                                            ? status : HttpStatus.BAD_GATEWAY,
                                    "Groq rejected the request");
                        }
                        var contentType = response.getHeaders().getContentType();
                        if (contentType == null || !MediaType.TEXT_EVENT_STREAM.isCompatibleWith(contentType)) {
                            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Expected an SSE response from Groq");
                        }
                        forwardLines(new BufferedReader(new InputStreamReader(body, UTF_8)), forward);
                    }
                    return null;
                });
    }

    private void forwardLines(BufferedReader reader, Predicate<String> forward) throws IOException {
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.startsWith("data:")) {
                String data = line.startsWith("data: ") ? line.substring(6) : line.substring(5);
                if (!forward.test(data) || DONE.equals(data)) {
                    return;
                }
            }
        }
        throw new IOException("Groq closed the SSE stream before [DONE]");
    }
}
