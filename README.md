# Local LLM Inference Gateway — Project 076

A loopback-only API gateway for real local Qwen inference. It validates model/configuration requests, admits one active generation with a bounded waiting queue, applies a shared request deadline and exposes incremental output through server-sent events. Structured errors and aggregate counters make overload, failure and recovery observable without logging raw prompts.

This is an independent educational service backed by an explicitly started, verified Ollama runtime. Personal documentation review, source walkthrough and independent practice remain pending. Bounded batching is reserved for the learner and unimplemented.

## Install and provision the pinned runtime

Use Python 3.12. Dependencies are pinned and hash-locked. Model download and runtime setup are explicit:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-deps --no-build-isolation -e .
.venv/bin/python scripts/setup_runtime.py
```

[Model/runtime provenance](docs/model.md) records exact revision, hashes, licensing, CPU settings and platform prerequisites. The macOS path requires the already installed pinned Ollama binary and an existing local identity; setup does not update the app or create global local keys. Linux x86_64 uses the verified release archive in a project-owned cache. Outside the isolated GitHub-hosted CI lifecycle, local startup also requires an existing Ollama identity on Linux. Missing or mismatched prerequisites fail explicitly.

## Start the local gateway

```sh
.venv/bin/python scripts/with_runtime.py -- .venv/bin/llmgateway serve --port 8076
```

The wrapper starts its own backend at `127.0.0.1:11476`, verifies the imported model manifest and passes its identity to the gateway. It refuses an occupied backend port and stops only its owned runtime/command process groups on exit. Keep this terminal open; use another terminal for the API requests below. The wrapper bounds the command session to 1,200 seconds. Verified model caches remain after shutdown.

```sh
curl http://127.0.0.1:8076/health
curl http://127.0.0.1:8076/models
curl http://127.0.0.1:8076/generate \
  --header 'Content-Type: application/json' \
  --data '{"model":"project100-qwen076:latest","prompt":"Write one short sentence about a blue kite.","temperature":0,"max_tokens":64,"deadline_seconds":30,"stream":false}'
curl --no-buffer http://127.0.0.1:8076/generate \
  --header 'Content-Type: application/json' \
  --data '{"model":"project100-qwen076:latest","prompt":"Name three ordinary colors.","temperature":0,"max_tokens":64,"deadline_seconds":30,"stream":true}'
```

The public request surface allows one fixed model, a nonblank prompt of at most 1,600 UTF-8 bytes, temperature 0–1, 1–128 output tokens and a deadline greater than zero and at most 60 seconds. It accepts no arbitrary backend URL, model download or external tool action. Bodies are capped at 8,192 bytes with a separate five-second upload deadline. Queue capacity is two waiting requests plus one active generation; the request deadline covers waiting and upstream work. [API behavior](docs/api.md) explains errors, streaming and limits.

## Real demonstration and verification

Stop the interactive gateway first so the wrapper can own an unused backend port.

```sh
.venv/bin/python scripts/with_runtime.py -- .venv/bin/llmgateway demo
```

Run the full reproducible quality pipeline with the same owned runtime boundary:

```sh
.venv/bin/python scripts/with_runtime.py -- .venv/bin/python scripts/ci_verify.py
```

This runs lint/format, tests with coverage, dependency consistency/audit, builds, and the clean installed-wheel demo. Logs and machine-readable receipts are written under `evidence/`; caches remain.

The demonstration runs actual cold, warm and streaming generations through the local HTTP service. [Runtime observations](docs/runtime-observations.md) records measured outputs and latency rather than claiming high throughput from a few samples. Tests of overload, disconnects and backend faults use deterministic protocol fixtures and are reported separately from actual model integration.

The first authoring run observed 2.006 seconds cold, 0.281 seconds warm and 0.489 seconds streaming, with first streamed text at 0.134 seconds. Cold/warm state was verified. The stream reached its 24-token cap and was explicitly truncated; neither three-word prompt produced exactly three words. [Full observations](docs/runtime-observations.md) retain the first run and a separate clean installed-wheel repetition. These samples do not establish throughput or semantic quality.

[Architecture](docs/architecture.md), [verification](docs/verification.md), [learning guide](docs/learning-guide.md) and [project report](docs/project-report.md) describe the implementation and its limits. The reserved challenge is to add bounded request batching with a fairness policy and a reproducible latency/throughput comparison. It is unimplemented.
