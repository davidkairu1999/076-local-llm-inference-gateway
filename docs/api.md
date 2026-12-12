# Local API contract

The gateway listens on loopback and forwards generation only to the independently verified fixed local model backend. It is a development interface rather than a public authenticated service.

| Endpoint | Purpose |
| --- | --- |
| `GET /health` | Inspect upstream health, queue state and aggregate metrics |
| `GET /models` | Return the allowlisted model identity and runtime metadata |
| `POST /generate` | Validate and run a bounded generation request, optionally streaming |

| Request field | Accepted value |
| --- | --- |
| `model` | `project100-qwen076:latest`; default this allowlisted name |
| `prompt` | Nonblank text, at most 1,600 UTF-8 bytes; reserved ChatML framing markers are rejected |
| `temperature` | 0–1; default 0 |
| `max_tokens` | Integer 1–128; default 64 |
| `deadline_seconds` | Greater than 0 and at most 60; default 30 |
| `stream` | Boolean; default false |

The body is limited to 8,192 bytes before parsing and must arrive within a separate five-second upload deadline; expiry returns HTTP 408 with `upload_deadline`. Requests reject extra fields, invalid numeric values and invalid model/configuration types. Validation errors expose bounded error types, locations and messages without echoing raw input values.

Admission permits one active request and two waiting requests. The monotonic deadline begins after body reading and validation, then covers queue waiting, upstream work and streaming send backpressure. It is separate from the five-second body-upload deadline; bounded response/process cleanup can add time after expiry. Queue-full overload is HTTP 429, deadline expiry is 504, backend unavailability or identity mismatch is 503, malformed/upstream protocol or output-limit failure is 502, oversized request body is 413, and invalid configuration is 422. Non-streaming disconnect handling records cancellation; an already disconnected client generally cannot consume its diagnostic response.

Ordinary errors have `{"error":{"code":"...","message":"..."}}`; validation uses `{"error":{"code":"validation","details":[...]}}`. `/health` returns 200 with `status: ready`, or 503 with `status: degraded`; its response contains upstream status, scheduler occupancy, counters and aggregate latency. `/models` exposes the allowlist and configured verified identity; use `/health` to check current backend availability.

Non-streaming success contains `model`, generated `text`, the actual backend `receipt`, and gateway `queue_seconds`/`elapsed_seconds`. SSE `token` data contains incremental `text`; terminal `done` data contains the model, receipt and gateway timings. The receipt includes actual prompt/generated token counts, output bytes, chunk count, backend load/total durations, completion reason and configuration. `done_reason: length` is reported as `truncated: true`; reaching the requested cap does not imply a complete answer.

Streaming responses use SSE `token`, `done` and `error` events. Text events carry incremental text; an event need not equal one tokenizer token. A client must inspect the terminal event, not infer successful completion merely from receiving HTTP headers or some text. Once streaming headers have been sent, later failures are represented as stream events and cleanup rather than a new HTTP status.

No API request can select a remote backend, trigger arbitrary model acquisition or execute tools. No authentication layer or public deployment is provided. Keep the documented loopback boundary. The gateway records counters and timing without recording raw prompts; synthetic demo artifacts intentionally retain generated output for verification.

Health counters apply to validated generation requests: `received`, `completed`, `overload`, `deadline`, `backend_error` and `cancelled`, with observed total/maximum latency and sample count. Validation/body-limit failures occur before admission. Counters describe this one gateway process and reset on restart; they are not durable telemetry or client-delivery acknowledgements.
