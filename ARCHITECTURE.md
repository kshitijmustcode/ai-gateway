# AI Gateway architecture

The chat path is an ordered pipeline. The auth filter identifies the tenant, the quota check admits the request, and cache lookup can complete the request before inference. On a miss or bypass, the semantic router picks a preferred provider and the provider chain owns circuit breaking and fallback.

## Java 21 virtual threads and SSE

Spring MVC hands each streaming response to an `SseEmitter`. The gateway reads the provider's body line by line with `RestClient` and writes each SSE frame as it arrives. The Spring task executor uses virtual threads, which keeps the blocking I/O code readable while allowing many requests to wait on the network. Client write failures stop the upstream relay, and emitter timeout and error callbacks cancel the worker.

WebFlux would express the I/O path as a reactive pipeline with backpressure and cancellation operators. That can be useful when most dependencies are already reactive. This gateway uses synchronous Redis and native ONNX calls, so a WebFlux migration would still need to keep those operations off event-loop threads. Virtual threads make waiting cheaper. They do not expand CPU capacity for embeddings or the connection budget for provider calls.

## Atomic Redis quotas

Each tenant has two token buckets in one Redis hash, one for requests and one for estimated prompt tokens. A Lua script refills both, checks both, and debits both in one atomic operation. A rejected request consumes neither bucket. Every gateway instance sharing Redis sees the same quota state.

Each request or token equals 60,000 integer credits. An RPM bucket refills at `rpmLimit` credits per millisecond, and the TPM bucket works the same way. The scale preserves fractional refill without accumulating rounding loss, with values bounded to stay exact in Lua's number representation. Each bucket can burst up to its capacity. The script clamps backward timestamps and expires idle state once the buckets could have refilled. The retry delay is based on whichever bucket needs longer to recover.

TPM uses estimated input tokens from message JSON bytes. Completion tokens are not reconciled in the current implementation. A cache hit still consumes request quota and estimated prompt tokens because admission happens first.

## Fail-closed quotas and fail-open caching

If Redis cannot confirm quota, the gateway returns `503`. Allowing requests through an unavailable limiter would remove the cost control precisely when the service cannot observe usage. Exhausted quotas return `429` and include the gateway rate-limit marker.

At request time, semantic cache lookup failures fall through to the provider, and cache write failures leave the completed response intact. The trade-off is extra upstream traffic and latency while caching is degraded. When semantic caching is enabled at startup, creating the index requires Redis Stack. A Redis outage that also prevents quota checks still blocks requests at the quota stage.

## Local embeddings and HNSW lookup

The gateway loads `all-MiniLM-L6-v2` and its tokenizer into the process. ONNX Runtime produces token representations, which the gateway mean-pools using the attention mask and L2-normalizes into a 384-dimensional vector. This avoids a remote embedding call at the cost of local memory and CPU. The router compares the prompt to two normalized centroids built from example prompts at startup.

Redis Stack indexes cache vectors with HNSW and searches by cosine distance. The top match is usable only if `distance < 0.08`, equivalent to similarity above 0.92. HNSW trades some recall for fast approximate search. Similar wording can still lead to a wrong answer, so lookup is scoped by tenant, requested model, temperature, and prior messages.

Prompt text that reaches the 256-token encoder limit, including special tokens, bypasses cache reads and writes. This prevents two prompts with the same encoded prefix from matching after the distinguishing suffix was truncated. Only eligible low-temperature requests can use the cache. Completed text responses expire after one hour.

## Provider circuit breakers and the stream boundary

Simple prompts prefer Groq and complex prompts prefer Gemini. The alternate provider can take over if the preferred one is unconfigured, its circuit is open, or a retryable upstream failure occurs before the gateway sends its first SSE frame. Retryable failures include upstream `429`, `5xx`, and transport errors.

Resilience4j keeps a breaker per provider in each gateway process. With the default settings, it evaluates a 20-call window after at least five calls and opens when the failure rate reaches 50%. After 15 seconds, the next eligible calls can enter half-open and probe recovery. An open breaker skips the upstream call, which reduces repeated outage traffic. Separate gateway instances learn provider health independently.

An SSE stream is committed to the first provider once the gateway sends a frame. Switching after that could mix generated text, chunk IDs, and provider metadata in one response. A mid-stream failure ends the incomplete stream without `[DONE]` and does not populate the cache.

## API key validation

The request filter requires a Bearer key and stores only the authenticated tenant context on the request. Configured keys are hashed with SHA-256 for comparison. A well-formed candidate is also hashed, and both fixed-length digests are checked with `MessageDigest.isEqual`. The comparison does not return early on the first differing byte. Authentication as a whole still includes header validation and other work with variable timing.

SHA-256 here supports comparing high-entropy API keys. Provider keys are separate from gateway client keys. The authenticated context contains only the tenant ID, RPM, and TPM limits.
