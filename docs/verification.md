# Verification

Release verification records actual lint/format checks, tests, coverage, dependency audit, source/wheel builds and an isolated installed-package demonstration. Counts and pass status are sealed only after those commands finish.

Deterministic software tests exercise invalid requests, allowlist/backend restrictions, queue saturation, deadlines, disconnects, cancellation, streaming boundaries, malformed upstream responses and recovery. These fixtures test operational behavior; they do not replace real model inference. The genuine demonstration measures cold/warm generation and streaming separately.

Runtime/session/listener cleanup, API child cleanup and isolated wheel-environment cleanup must come from actual receipts. Persistent verified model caches may be retained and must be disclosed. Project-local cleanup does not establish a snapshot of unrelated servers or all global state.

After the README install/setup steps and with the owned backend port unused, reproduce the complete pipeline with `.venv/bin/python scripts/with_runtime.py -- .venv/bin/python scripts/ci_verify.py`. The wrapper records runtime and child-process cleanup separately; `ci_verify.py` writes each gate log and the installed-package demonstration evidence.

[First authoring observations](first-http-demo.json) and [clean installed-wheel observations](installed-http-demo.json) retain separate actual requests, loaded-state checks, SSE output and cleanup. The first three-word replies failed that wording instruction and the stream hit its token cap; runtime PASS does not grade answer semantics. Final quality, packaging and runtime receipts are sealed from their own measured runs.

Cold and warm requests used different short prompts and generated different output lengths; these single observations are not a controlled speedup estimate. Observed model loading state and runtime load durations support the cold/warm labels. The local package receipt describes the build before evidence sealing; Linux CI rebuilds and verifies the final committed documentation.

## Recorded authoring verification — 2026-12-12 (America/New_York)

The full quality runner passed: Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel demonstration.

- Tests: 101 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 747/995 (75.08%).
- Branches: 207/328 (63.11%).
- Combined coverage: 72.11%.
- Dependency audit: 54 distributions, 0 known findings at audit time.
- Installed wheel: verified package import from isolated environment; real synthetic demo passed; temporary wheel environment removed.

Machine-readable measurements: [quality.json](quality.json). Actual captured demonstration: [demo.txt](demo.txt). This authoring evidence is distinct from Linux GitHub Actions; the batch release checkpoint records the matching published SHA and successful CI run. Dependency audit coverage does not constitute a complete native-library or container image security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
