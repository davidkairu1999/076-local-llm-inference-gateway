# Actual runtime observations

The first authoring demonstration exercised real Qwen generation through an independently started local gateway and verified Ollama runtime. All three requests returned HTTP 200 and the SSE stream reached a terminal receipt. This is an operational integration result, not a semantic-quality score or throughput benchmark.

The complete [first-run receipt](first-http-demo.json) retains synthetic prompts, actual text/events, token counts, model identity, loaded-state checks and API cleanup. Its [runtime lifecycle](first-runtime.json) is separate. The later [installed-wheel demonstration](installed-http-demo.json) remains a distinct receipt rather than overwriting these observations.

| First authoring observation | Loaded before call | HTTP wall time | Backend load time | Generated tokens / cap | Completion |
| --- | --- | ---: | ---: | ---: | --- |
| Cold non-streaming | No | 2.006041 s | 1.566750 s | 8 / 16 | stop; not truncated |
| Warm non-streaming | Yes | 0.281279 s | 0.000616 s | 12 / 16 | stop; not truncated |
| Warm SSE streaming | Yes | 0.489487 s | 0.000561 s | 24 / 24 | length; truncated=true |

The first stream emitted nonempty text after **0.133692 seconds**, then delivered 24 text events and a terminal `done` event. An event need not generally equal one tokenizer token. The terminal `truncated=true` remains meaningful even though the received text includes the numbers one through five; reaching the cap does not establish natural completion.

The installed-wheel repetition observed HTTP wall times of **2.532176 seconds cold, 0.291249 seconds warm and 0.513586 seconds streaming**. These are separate samples from the same local verification session, not an aggregated statistical benchmark. The complete receipt preserves its own generated text, loaded states, tokens, streaming metadata and cleanup. CI may produce different timings or text on another platform.

## State, settings and timing scope

A trusted demonstration-only helper verifies the fixed model identity, unloads that owned model and observes its absence through `/api/ps` before the cold request. Residency is observed before the warm and streaming calls. These helpers are not public gateway endpoints and cannot target unrelated models/backends. Settings were Ollama 0.40.19, Qwen2.5-0.5B Q4_K_M, CPU with two threads, context 2,048, seed 76, temperature zero and 60-second keep-alive.

Each run has one cold sample, one warm sample and one streaming sample. Prompts and output lengths differ and requests are sequential. The lower warm time is consistent with measured residency and a smaller backend load duration, but this is not a controlled repeated performance estimate, saturation test or production-capacity claim. HTTP wall time includes the request, validation/admission, upstream work and response consumption. Runtime/API startup, explicit cold preparation and teardown are outside that per-call timing. Backend durations are runtime-reported values, not independent process profiles.

## Actual output limitations

The first cold prompt requested exactly three words about a blue robot. The output was `Blue robot, intelligent, autonomous.` The warm prompt requested exactly three words about a green robot; the output was `Green robot, environmentally friendly, self-sustaining.` Neither met the exact three-word instruction. Operational success does not grade instruction following or factual correctness.

The first streaming prompt was `Count from one to five.` The received text was:

```text
Sure, here are the numbers from one to five:

1, 2, 3, 4, 5
```

The 24-token length completion is preserved rather than presented as an untruncated answer. No semantic-quality percentage is assigned to these three integration prompts.

## Cleanup

Both demonstrations ended with health ready, three received/completed requests, zero active generations and zero waiting requests. Their owned API processes exited, ephemeral listeners closed and temporary files were removed. Runtime wrapper/command cleanup is recorded separately in release receipts. Verified model/runtime caches remain. These scoped observations do not certify unrelated servers or all global configuration.
