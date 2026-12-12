# Architecture

The independent FastAPI application bounds request bodies to 8,192 bytes with a separate five-second upload deadline, then validates each request before admission to a FIFO queue. One generation is active and at most two requests wait. The same monotonic deadline applies to queue waiting and upstream work. A bounded local client verifies the fixed runtime version/model identity and reads real generation from the owned Ollama server. Non-streaming requests collect the bounded text; streaming requests expose incremental SSE events with terminal metadata or a structured error.

```mermaid
flowchart LR
  C[Loopback client] --> V[Body and configuration validation]
  V --> Q[FIFO admission: 1 active, 2 waiting]
  Q --> U[Verified local model runtime]
  U --> P[Bounded NDJSON parser]
  P --> J[Collected JSON or SSE events]
  J --> C
  Q --> O[429 when full]
  Q -. deadline or cancellation .-> R[Close upstream and release slot]
  U -. deadline or disconnect .-> R
```

The model allowlist is `project100-qwen076:latest`, imported from a pinned, hash-verified Qwen2.5-0.5B Q4_K_M artifact. Gateway HTTP and backend HTTP use distinct loopback ports. The backend client accepts only the fixed trusted loopback destination, does not inherit ambient proxies and follows no redirects. There is no request field for arbitrary URLs, downloading a model, shell execution, files or tools.

Queue cancellation, expiry and stream disconnect must release the generation slot and close the upstream response. Aggregate request/error/latency counters support inspection without raw prompt logging. Actual behavior is verified with both deterministic software failure paths and a genuine local model demonstration; passing a fixture test does not establish model quality or production-scale capacity.

The runtime wrapper owns its started process sessions and project cache. It verifies downloaded artifacts, the imported model-layer hash, runtime version and inventory manifest before exposing the identity to the gateway. Cleanup is limited to owned processes; persistent model caches remain. Existing services on an occupied owned port cause explicit refusal rather than takeover.

The configured 2,048-token context, 1,600-byte prompt and at most 128 generated tokens bound this educational example. A byte limit is not an exact tokenizer count; the client also checks reported prompt/output token consumption. Two CPU inference threads, one active generation and a 60-second model keep-alive limit the resource profile. These bounds do not establish a throughput or arbitrary hostile-input guarantee.

Batching is not implemented. [API](api.md), [model provenance](model.md), [measured runtime behavior](runtime-observations.md) and [verification](verification.md) give the concrete contracts and observed results.
