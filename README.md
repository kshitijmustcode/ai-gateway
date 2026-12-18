# AI Gateway

A Java 21 and Spring Boot gateway that exposes an OpenAI-compatible streaming chat endpoint. It authenticates clients, enforces per-tenant Redis quotas, serves eligible semantic cache hits, and routes misses to Groq or Gemini. If an upstream fails before streaming begins, it can try the other provider.

```mermaid
flowchart LR
    Client -->|POST /v1/chat/completions| Auth[API key filter]
    Auth --> Quota[Redis Lua quota]
    Quota --> Lookup[Semantic cache lookup]
    Lookup -->|Hit| SSE[SSE response]
    Lookup -->|Miss or bypass| Router[MiniLM semantic router]
    Router --> Chain[Provider chain and circuit breakers]
    Chain --> Groq
    Chain --> Gemini
    Chain --> SSE
    Chain -->|Completed cacheable response| Redis[(Redis Stack)]
    Lookup <--> Redis
    Quota <--> Redis
    SSE -. Gateway metrics .-> Prometheus --> Grafana
```

## Run locally

Requirements are JDK 21, IntelliJ IDEA or Maven, and Docker with Compose. From the project root, start Redis Stack, Prometheus, and Grafana:

```bash
docker compose up -d
docker compose ps
```

The Spring Boot application runs on the host on port 8080. The Compose Prometheus config scrapes `host.docker.internal:8080`, which Docker Desktop provides.

Download the model and matching tokenizer into the local model directory:

```bash
mkdir -p models/all-MiniLM-L6-v2
curl -fL https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/main/onnx/model.onnx \
  -o models/all-MiniLM-L6-v2/model.onnx
curl -fL https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/main/tokenizer.json \
  -o models/all-MiniLM-L6-v2/tokenizer.json
```

Open `pom.xml` in IntelliJ as a Maven project, select JDK 21, and create a run configuration for `com.example.aigateway.AiGatewayApplication`. Set its working directory to the project root and add these values in **Run → Edit Configurations → Environment variables**. Keep secrets in your local run configuration.

| Variable | Local value |
| --- | --- |
| `GROQ_API_KEY` | Your Groq provider key |
| `GEMINI_API_KEY` | Your Gemini provider key. Leave empty to route complex requests to Groq. |
| `GATEWAY_API_KEY` | A client key you choose for the Pro tenant |
| `BURST_API_KEY` | A different client key you choose for the Free tenant |
| `SEMANTIC_CACHE_ENABLED` | `true` to enable the cache and semantic routing by default |

Start the application. To test the endpoint, set `GATEWAY_API_KEY` in your terminal to the same Pro key configured in IntelliJ and send a streaming request:

```bash
curl -iN http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer ${GATEWAY_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"gateway-auto","messages":[{"role":"user","content":"How do I reset my password?"}],"temperature":0.3,"stream":true}'
```

A successful stream ends with `data:[DONE]`. Retry the request after the initial cache write to see `X-Cache: HIT`. Gateway quota rejections return `429`, `Retry-After`, and `X-Rate-Limit-Source: gateway`.

## Metrics and load testing

![Grafana dashboard showing P95 time to first SSE chunk, semantic cache hit ratio, rate-limit rejections, and provider routing and failover](docs/images/grafana-dashboard.png)

1. Open [Prometheus targets](http://localhost:9090/targets) and check that `ai-gateway` is up.
2. Open [Grafana](http://localhost:3000), go to **Dashboards → New → Import**, and upload [grafana/dashboards/ai-gateway.json](grafana/dashboards/ai-gateway.json). The Compose stack provisions the dashboard's Prometheus data source.
3. With k6 and the [xk6-sse extension](https://github.com/phymbert/xk6-sse) available, export the same two gateway keys in the terminal and run:

```bash
BASE_URL=http://localhost:8080 MODEL=gateway-auto k6 run benchmarks/chat-load.js
```

Prefix the command with `BENCHMARK_SMOKE=1` for one request per workload. The full run ramps to 150 virtual users in two minutes. It sends traffic to any live providers configured on the gateway, so use a test environment or stub providers for controlled runs. The k6 TTFT measures the first visible token at the client. The Grafana timer measures the first SSE flush at the server. Keep those definitions and the test setup with any benchmark numbers you publish.

## Verify

Run `mvn verify` with Docker running. The tests use Redis Stack containers and mock provider endpoints, so they require no provider keys. Tests that use MiniLM require the two model files above.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design decisions and trade-offs.
