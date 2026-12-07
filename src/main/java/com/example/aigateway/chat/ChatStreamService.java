package com.example.aigateway.chat;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.FutureTask;

@Service
final class ChatStreamService {

    private static final Logger log = LoggerFactory.getLogger(ChatStreamService.class);
    private static final long STREAM_TIMEOUT_MILLIS = Duration.ofMinutes(2).toMillis();

    private final GroqChatClient groq;
    private final AsyncTaskExecutor executor;

    ChatStreamService(GroqChatClient groq, @Qualifier("applicationTaskExecutor") AsyncTaskExecutor executor) {
        this.groq = groq;
        this.executor = executor;
    }

    SseEmitter stream(ChatCompletionRequest request) {
        groq.requireConfiguration();
        var emitter = new SseEmitter(STREAM_TIMEOUT_MILLIS);
        var task = new FutureTask<Void>(() -> relay(request, emitter), null);
        emitter.onTimeout(() -> task.cancel(true));
        emitter.onError(error -> task.cancel(true));
        emitter.onCompletion(() -> task.cancel(true));
        executor.execute(task);
        return emitter;
    }

    private void relay(ChatCompletionRequest request, SseEmitter emitter) {
        var connection = new Downstream(emitter);
        try {
            groq.stream(request, connection::send);
            if (connection.connected) {
                emitter.complete();
            }
        } catch (ResponseStatusException failure) {
            finishWithError(connection, failure);
        } catch (RuntimeException failure) {
            log.debug("Groq stream failed ({})", failure.getClass().getSimpleName());
            finishWithError(connection, new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Groq stream failed"));
        }
    }

    private void finishWithError(Downstream connection, ResponseStatusException failure) {
        if (connection.connected && !Thread.currentThread().isInterrupted()) {
            connection.emitter.completeWithError(failure);
        }
    }

    private static final class Downstream {

        private final SseEmitter emitter;
        private boolean connected = true;

        private Downstream(SseEmitter emitter) {
            this.emitter = emitter;
        }

        private boolean send(String data) {
            try {
                emitter.send(SseEmitter.event().data(data));
                return true;
            } catch (IOException | IllegalStateException disconnected) {
                // The servlet container handles the failed write. Returning closes the upstream body.
                connected = false;
                return false;
            }
        }
    }
}
