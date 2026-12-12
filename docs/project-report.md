# Project 076 report

Built an independent local LLM API gateway with a fixed verified model allowlist, health/metadata endpoints, strict input/configuration validation, one active generation, two FIFO waiting positions, overload handling, shared generation deadlines, separate upload bounds, cancellation cleanup, SSE streaming and aggregate operational counters without raw prompt logging.

The first authoring demonstration made three real HTTP requests to Qwen2.5-0.5B Q4_K_M through owned Ollama 0.40.19. Verified absent-before-cold and loaded-before-warm states accompanied wall times of 2.006041, 0.281279 and 0.489487 seconds for cold, warm and streaming requests; streamed text first arrived at 0.133692 seconds. All returned HTTP 200. Streaming reached its requested 24-token cap and retained `truncated=true`. Both non-streaming outputs failed the exact three-word instruction; no semantic-quality score is claimed.

The clean installed-wheel repetition separately observed 2.532176 seconds cold, 0.291249 seconds warm and 0.513586 seconds streaming. Both runs ended with zero active/queued requests and observed API process/listener/temporary-file cleanup. Runtime and command-group cleanup are separately sealed by release QA. Verified caches remain; complete raw output and token/load metadata are preserved for each run. These few sequential samples do not establish production throughput.

Draft résumé evidence: “Built a local Qwen inference API with a verified model allowlist, bounded FIFO queue, deadlines, cancellation cleanup and SSE streaming; measured real cold/warm/stream requests and retained token-limit truncation and model-output limitations.” This describes verified engineering work and observed integration behavior, not production-capacity or semantic-quality guarantees.

This single-process loopback service has no public authentication/deployment layer or distributed scheduler. Personal documentation review, source walkthrough and independent practice remain pending. Bounded batching with a fairness policy and reproducible latency/throughput comparison is reserved and unimplemented.
