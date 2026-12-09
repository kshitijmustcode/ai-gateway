package com.example.aigateway.chat;

import com.example.aigateway.auth.TenantContext;
import com.example.aigateway.metrics.GatewayMetricsService;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
final class ChatCompletionsController {

    private final ChatStreamService service;

    ChatCompletionsController(ChatStreamService service) {
        this.service = service;
    }

    @PostMapping(path = "/v1/chat/completions", consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter stream(@RequestBody ChatCompletionRequest request,
                      @RequestAttribute(TenantContext.REQUEST_ATTRIBUTE) TenantContext tenant,
                      @RequestAttribute(GatewayMetricsService.TIMING_ATTRIBUTE) GatewayMetricsService.StreamTiming timing,
                      HttpServletResponse response) {
        if (!Boolean.TRUE.equals(request.stream())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "This endpoint requires stream=true");
        }
        if (request.model() == null || request.model().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "model is required");
        }
        if (request.messages() == null || request.messages().isEmpty() || request.messages().stream()
                .anyMatch(message -> message == null || message.role() == null || message.role().isBlank())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "messages must contain at least one message with a role");
        }
        Double temperature = request.temperature();
        if (temperature != null && (!Double.isFinite(temperature) || temperature < 0 || temperature > 2)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "temperature must be between 0 and 2");
        }
        return service.stream(request, tenant, timing, response);
    }
}
