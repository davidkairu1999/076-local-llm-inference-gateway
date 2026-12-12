# Learning guide

All personal learning remains pending. Implementation, tests and publication do not establish that the learner has reviewed or independently understood the system.

1. **Pending documentation review:** explain model/runtime identity, trusted loopback routing, context/output bounds and the difference between cold load cost and warm inference.
2. **Pending source walkthrough:** trace request validation, FIFO admission, queue saturation, one active slot, the shared deadline and slot release after success, cancellation or failure.
3. **Pending streaming review:** follow backend NDJSON to gateway SSE; distinguish text deltas, terminal metadata and errors after response headers have already been sent.
4. **Pending evidence review:** compare real cold/warm/stream observations with deterministic queue, timeout and disconnect fixtures. Explain why a few local samples do not establish production throughput or semantic model quality.
5. **Pending independent challenge:** add bounded request batching with a fairness policy; preserve the baseline and report reproducible latency/throughput effects, queue starvation risks and regressions.

The batching challenge is reserved and unimplemented. Mark learning complete only after personal documentation review, a code walkthrough and an independently implemented change are genuinely verified.
