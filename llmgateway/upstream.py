"""Strict, bounded streaming against one verified local Ollama model."""

import asyncio
import json
import math
import os
import re
import time
from copy import deepcopy

import httpx

BASE_URL = "http://127.0.0.1:11476"
MODEL_NAME = "project100-qwen076:latest"
MODEL_ID = "Qwen/Qwen2.5-0.5B-Instruct-GGUF"
MODEL_REVISION = "9217f5db79a29953eb74d5343926648285ec7e67"
WEIGHT_SHA256 = "74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db"
RUNTIME_VERSION = "0.40.19"
MAX_PROMPT_BYTES = 1600
MAX_OUTPUT_BYTES = 8192
MAX_FRAME_BYTES = 8192
MAX_RESPONSE_BYTES = 131072
MAX_TOKENS = 128
CONTEXT_TOKENS = 2048


class BackendError(ValueError):
    def __init__(self, code, status, message, receipt=None):
        super().__init__(message)
        self.code = code
        self.status = status
        self.receipt = deepcopy(receipt or {})


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise BackendError("backend_protocol", 502, "duplicate JSON key in upstream response")
        result[key] = value
    return result


def _finite(value):
    parsed = float(value)
    if not math.isfinite(parsed):
        raise BackendError("backend_protocol", 502, "nonfinite upstream JSON number")
    return parsed


def _constant(value):
    raise BackendError("backend_protocol", 502, "nonfinite upstream JSON constant")


def _parse(data):
    try:
        return json.loads(
            data, object_pairs_hook=_pairs, parse_constant=_constant, parse_float=_finite
        )
    except (ValueError, UnicodeError, RecursionError) as error:
        if isinstance(error, BackendError):
            raise
        raise BackendError("backend_protocol", 502, "malformed upstream JSON") from error


def _deadline(deadline):
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise BackendError("invalid_request", 422, "deadline must be finite monotonic time")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise BackendError("deadline", 504, "request deadline has expired")
    if remaining > 120:
        raise BackendError("invalid_request", 422, "remaining deadline exceeds 120 seconds")
    return remaining


def _validate(prompt, config):
    if not isinstance(prompt, str) or not prompt.strip():
        raise BackendError("invalid_request", 422, "prompt must be a nonblank string")
    try:
        size = len(prompt.encode("utf-8"))
    except UnicodeError as error:
        raise BackendError("invalid_request", 422, "prompt must contain valid Unicode") from error
    if size > MAX_PROMPT_BYTES:
        raise BackendError("input_limit", 422, "prompt exceeds 1600 UTF-8 bytes")
    if any(token in prompt for token in ("<|im_start|>", "<|im_end|>", "<|endoftext|>")):
        raise BackendError("invalid_request", 422, "prompt contains reserved model role tokens")
    if not isinstance(config, dict) or set(config) != {"temperature", "max_tokens"}:
        raise BackendError("invalid_request", 422, "configuration needs temperature and max_tokens")
    count, temperature = config["max_tokens"], config["temperature"]
    if type(count) is not int or not 1 <= count <= MAX_TOKENS:
        raise BackendError("invalid_request", 422, "max_tokens must be an integer in [1,128]")
    if (
        type(temperature) not in (int, float)
        or not math.isfinite(temperature)
        or not 0 <= temperature <= 1
    ):
        raise BackendError("invalid_request", 422, "temperature must be finite and in [0,1]")
    return size


class LocalBackend:
    model_id = MODEL_NAME

    def __init__(self, *, base_url=None, model=None, transport=None):
        self.base_url = (
            os.getenv("PROJECT100_OLLAMA_URL", BASE_URL) if base_url is None else base_url
        )
        selected = os.getenv("PROJECT100_OLLAMA_MODEL", MODEL_NAME) if model is None else model
        if self.base_url != BASE_URL or selected != MODEL_NAME:
            raise BackendError(
                "untrusted_backend", 503, "only the fixed loopback model is permitted"
            )
        digest = os.getenv("PROJECT100_OLLAMA_DIGEST", "")
        if re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise BackendError("unverified_runtime", 503, "start the owned runtime wrapper first")
        self._transport = transport
        self._identity = {
            "model_id": MODEL_ID,
            "revision": MODEL_REVISION,
            "weight_sha256": WEIGHT_SHA256,
            "quantization": "Q4_K_M",
            "imported_model": MODEL_NAME,
            "imported_manifest_sha256": digest,
            "tokenizer": "Qwen2 embedded GGUF; covered by weight hash and pinned Ollama runtime",
        }

    @property
    def identity(self):
        return deepcopy(self._identity)

    @property
    def runtime(self):
        return {
            "name": "Ollama",
            "version": RUNTIME_VERSION,
            "base_url": BASE_URL,
            "num_ctx": CONTEXT_TOKENS,
            "num_thread": 2,
            "num_gpu": 0,
            "seed": 76,
            "keep_alive": "60s",
            "max_prompt_utf8_bytes": MAX_PROMPT_BYTES,
            "max_output_tokens": MAX_TOKENS,
        }

    def _client(self, remaining):
        return httpx.AsyncClient(
            headers={"Accept-Encoding": "identity"},
            trust_env=False,
            follow_redirects=False,
            timeout=httpx.Timeout(remaining),
            transport=self._transport,
        )

    async def _metadata(self, client, endpoint):
        async with client.stream("GET", self.base_url + endpoint) as response:
            if response.status_code != 200:
                raise BackendError("backend_error", 502, "local runtime metadata request failed")
            data = bytearray()
            async for block in response.aiter_bytes(chunk_size=4096):
                data.extend(block)
                if len(data) > 65536:
                    raise BackendError(
                        "backend_protocol", 502, "runtime metadata exceeds byte limit"
                    )
        return _parse(data)

    async def _verify_identity(self, client):
        version = await self._metadata(client, "/api/version")
        if not isinstance(version, dict) or version.get("version") != RUNTIME_VERSION:
            raise BackendError("runtime_mismatch", 503, "unexpected local runtime version")
        inventory = await self._metadata(client, "/api/tags")
        if not isinstance(inventory, dict) or not isinstance(inventory.get("models"), list):
            raise BackendError("backend_protocol", 502, "invalid local model inventory")
        models = [
            row
            for row in inventory["models"]
            if isinstance(row, dict) and row.get("name") == MODEL_NAME
        ]
        digest = models[0].get("digest") if len(models) == 1 else None
        if (
            not isinstance(digest, str)
            or digest.removeprefix("sha256:") != self._identity["imported_manifest_sha256"]
        ):
            raise BackendError(
                "model_mismatch", 503, "local model digest differs from verified import"
            )

    async def health(self, deadline=None):
        deadline = time.monotonic() + 3 if deadline is None else deadline
        remaining = _deadline(deadline)
        try:
            async with asyncio.timeout_at(deadline):
                async with self._client(remaining) as client:
                    await self._verify_identity(client)
            return {
                "status": "ready",
                "model_id": self.model_id,
                "identity": self.identity,
                "runtime": self.runtime,
            }
        except (TimeoutError, httpx.TimeoutException) as error:
            raise BackendError("deadline", 504, "runtime health deadline exceeded") from error
        except httpx.HTTPError as error:
            raise BackendError(
                "backend_unavailable", 503, "local runtime is unavailable"
            ) from error

    def _frame(self, line, state, config):
        if not line.strip():
            return None
        if len(line) > MAX_FRAME_BYTES:
            raise BackendError("backend_protocol", 502, "upstream frame exceeds byte limit")
        if state["terminal"] is not None:
            raise BackendError("backend_protocol", 502, "upstream data followed the terminal frame")
        frame = _parse(line)
        if not isinstance(frame, dict) or "error" in frame:
            raise BackendError("backend_protocol", 502, "invalid upstream generation frame")
        if frame.get("model") != MODEL_NAME or type(frame.get("done")) is not bool:
            raise BackendError("backend_protocol", 502, "unexpected model or completion flag")
        fragment = frame.get("response")
        if not isinstance(fragment, str):
            raise BackendError("backend_protocol", 502, "upstream fragment must be text")
        try:
            size = len(fragment.encode("utf-8"))
        except UnicodeError as error:
            raise BackendError(
                "backend_protocol", 502, "upstream text contains invalid Unicode"
            ) from error
        if state["output_bytes"] + size > MAX_OUTPUT_BYTES:
            raise BackendError("output_limit", 502, "upstream output exceeds byte limit")
        if frame["done"]:
            count, prompt = frame.get("eval_count"), frame.get("prompt_eval_count")
            if type(count) is not int or not 0 <= count <= config["max_tokens"]:
                raise BackendError("output_limit", 502, "upstream violated requested token limit")
            if type(prompt) is not int or not 1 <= prompt <= CONTEXT_TOKENS - config["max_tokens"]:
                raise BackendError(
                    "context_limit", 502, "prompt consumption exceeds reserved context"
                )
            if frame.get("done_reason") not in {"stop", "length"}:
                raise BackendError("backend_protocol", 502, "unknown upstream completion reason")
            for field in ("load_duration", "total_duration"):
                if type(frame.get(field)) is not int or frame[field] < 0:
                    raise BackendError("backend_protocol", 502, "invalid runtime duration metadata")
            state["terminal"] = {
                "generated_tokens": count,
                "prompt_tokens": prompt,
                "load_duration_ns": frame["load_duration"],
                "total_duration_ns": frame["total_duration"],
                "done_reason": frame["done_reason"],
                "truncated": frame["done_reason"] == "length",
            }
        state["output_bytes"] += size
        if fragment:
            state["parts"].append(fragment)
            state["streamed_chunks"] += 1
            return {"type": "token", "text": fragment}
        return None

    async def stream(self, prompt, config, deadline):
        started = time.monotonic()
        state = {"terminal": None, "parts": [], "output_bytes": 0, "streamed_chunks": 0}
        try:
            prompt_bytes = _validate(prompt, config)
            remaining = _deadline(deadline)
            framed = (
                "<|im_start|>system\nYou are a helpful assistant.<|im_end|>\n"
                f"<|im_start|>user\n{prompt}<|im_end|>\n<|im_start|>assistant\n"
            )
            payload = {
                "model": MODEL_NAME,
                "prompt": framed,
                "raw": True,
                "stream": True,
                "keep_alive": "60s",
                "options": {
                    "temperature": config["temperature"],
                    "num_predict": config["max_tokens"],
                    "num_ctx": CONTEXT_TOKENS,
                    "num_thread": 2,
                    "num_gpu": 0,
                    "seed": 76,
                    "stop": ["<|im_end|>", "<|endoftext|>"],
                },
            }
            async with asyncio.timeout_at(deadline):
                async with self._client(remaining) as client:
                    await self._verify_identity(client)
                    async with client.stream(
                        "POST", self.base_url + "/api/generate", json=payload
                    ) as response:
                        if response.status_code != 200:
                            raise BackendError(
                                "backend_error", 502, "local generation request failed"
                            )
                        if (
                            response.headers.get("Content-Encoding", "identity").lower()
                            != "identity"
                        ):
                            raise BackendError(
                                "backend_protocol",
                                502,
                                "compressed upstream streams are not supported",
                            )
                        pending, total = bytearray(), 0
                        # Consume network chunks immediately; do not coalesce small model frames.
                        async for block in response.aiter_raw():
                            total += len(block)
                            if total > MAX_RESPONSE_BYTES:
                                raise BackendError(
                                    "backend_protocol", 502, "upstream stream exceeds byte limit"
                                )
                            pending.extend(block)
                            while b"\n" in pending:
                                line, _, rest = pending.partition(b"\n")
                                pending = bytearray(rest)
                                event = self._frame(line, state, config)
                                if event is not None:
                                    yield event
                            if len(pending) > MAX_FRAME_BYTES:
                                raise BackendError(
                                    "backend_protocol",
                                    502,
                                    "upstream unterminated frame exceeds byte limit",
                                )
                        if pending.strip():
                            event = self._frame(pending, state, config)
                            if event is not None:
                                yield event
            if state["terminal"] is None:
                raise BackendError(
                    "backend_protocol", 502, "upstream ended without a terminal frame"
                )
            receipt = {
                **state["terminal"],
                "model": self.identity,
                "runtime": self.runtime,
                "configuration": deepcopy(config),
                "prompt_utf8_bytes": prompt_bytes,
                "output_utf8_bytes": state["output_bytes"],
                "streamed_chunks": state["streamed_chunks"],
                "observed_seconds": time.monotonic() - started,
            }
            yield {"type": "done", "receipt": receipt}
        except (TimeoutError, httpx.TimeoutException) as error:
            raise BackendError(
                "deadline",
                504,
                "local generation deadline exceeded",
                {
                    "partial_text": "".join(state["parts"]),
                    "observed_seconds": time.monotonic() - started,
                },
            ) from error
        except httpx.HTTPError as error:
            raise BackendError(
                "backend_unavailable",
                503,
                "local runtime connection failed",
                {
                    "partial_text": "".join(state["parts"]),
                    "observed_seconds": time.monotonic() - started,
                },
            ) from error
        except BackendError as error:
            error.receipt = {
                "partial_text": "".join(state["parts"]),
                "output_utf8_bytes": state["output_bytes"],
                "observed_seconds": time.monotonic() - started,
            }
            raise

    async def generate(self, prompt, config, deadline):
        pieces, receipt = [], None
        stream = self.stream(prompt, config, deadline)
        try:
            async for event in stream:
                if event["type"] == "token":
                    pieces.append(event["text"])
                else:
                    receipt = event["receipt"]
        finally:
            await stream.aclose()
        return {"text": "".join(pieces), "receipt": receipt}
