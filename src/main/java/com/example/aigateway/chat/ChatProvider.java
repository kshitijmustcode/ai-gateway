package com.example.aigateway.chat;

import java.util.function.Predicate;

interface ChatProvider {

    String name();

    boolean configured();

    /** Returns whether the upstream reached [DONE] and the downstream accepted it. */
    boolean stream(ChatCompletionRequest request, Predicate<String> forward);
}
