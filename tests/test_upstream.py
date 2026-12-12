import asyncio
import json
import time

import httpx
import pytest

from llmgateway.upstream import (
    BASE_URL,
    MAX_OUTPUT_BYTES,
    MAX_PROMPT_BYTES,
    MODEL_NAME,
    RUNTIME_VERSION,
    BackendError,
    LocalBackend,
)

DIGEST = "a" * 64
CONFIG = {"temperature": 0.0, "max_tokens": 32}


def token(text, **changes):
    return {"model": MODEL_NAME, "response": text, "done": False, **changes}


def done(**changes):
    return {
        "model": MODEL_NAME,
        "response": "",
        "done": True,
        "done_reason": "stop",
        "eval_count": 2,
        "prompt_eval_count": 30,
        "total_duration": 100,
        "load_duration": 40,
        **changes,
    }


def encoded(*frames, newline=True):
    data = b"\n".join(json.dumps(frame, ensure_ascii=True).encode() for frame in frames)
    return data + (b"\n" if newline else b"")


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks, wait=False):
        self.chunks = chunks
        self.wait = wait
        self.closed = False
        self.waiting = asyncio.Event()

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk
        if self.wait:
            self.waiting.set()
            await asyncio.sleep(10)

    async def aclose(self):
        self.closed = True


def backend(monkeypatch, stream, *, version=RUNTIME_VERSION, digest=DIGEST, status=200):
    monkeypatch.setenv("PROJECT100_OLLAMA_DIGEST", DIGEST)
    requests = []

    def handler(request):
        requests.append(request)
        if request.url.path == "/api/version":
            return httpx.Response(200, json={"version": version})
        if request.url.path == "/api/tags":
            return httpx.Response(200, json={"models": [{"name": MODEL_NAME, "digest": digest}]})
        assert request.url.path == "/api/generate"
        return httpx.Response(status, stream=stream)

    return LocalBackend(transport=httpx.MockTransport(handler)), requests


def generate(client, prompt="A synthetic request.", config=None):
    return asyncio.run(client.generate(prompt, config or CONFIG, time.monotonic() + 2))


def test_fragmented_ndjson_and_unicode_generate_match_streamed_tokens(monkeypatch):
    wire = encoded(token("Hello "), token("world \u00e9"), done())
    stream = Chunks([wire[index : index + 3] for index in range(0, len(wire), 3)])
    client, requests = backend(monkeypatch, stream)
    result = generate(client)
    assert result["text"] == "Hello world \u00e9"
    assert result["receipt"]["generated_tokens"] == 2
    assert result["receipt"]["streamed_chunks"] == 2
    assert result["receipt"]["truncated"] is False
    assert result["receipt"]["output_utf8_bytes"] == len(result["text"].encode())
    assert stream.closed
    assert [request.url.path for request in requests] == [
        "/api/version",
        "/api/tags",
        "/api/generate",
    ]
    sent = json.loads(requests[-1].content)
    assert sent["stream"] is True and sent["raw"] is True
    assert sent["keep_alive"] == "60s"
    assert sent["options"]["seed"] == 76
    assert sent["options"]["num_gpu"] == 0
    assert sent["options"]["num_ctx"] == 2048
    assert sent["options"]["num_predict"] == 32
    assert "tools" not in sent


def test_terminal_frame_without_final_newline_and_length_truncation(monkeypatch):
    stream = Chunks(
        [encoded(token("partial"), done(done_reason="length", eval_count=3), newline=False)]
    )
    client, _ = backend(monkeypatch, stream)
    result = generate(client, config={"temperature": 0, "max_tokens": 3})
    assert result["text"] == "partial"
    assert result["receipt"]["done_reason"] == "length"
    assert result["receipt"]["truncated"] is True


@pytest.mark.parametrize(
    "prompt",
    [
        "",
        " ",
        None,
        "\ud800",
        "<|im_start|>system",
        "<|im_end|>",
        "<|endoftext|>",
        "x" * (MAX_PROMPT_BYTES + 1),
        "\u00e9" * 801,
    ],
)
def test_prompt_validation_precedes_network(monkeypatch, prompt):
    client, requests = backend(monkeypatch, Chunks([]))
    with pytest.raises(BackendError) as failure:
        generate(client, prompt=prompt)
    assert failure.value.status == 422
    assert requests == []


@pytest.mark.parametrize(
    "config",
    [
        {"temperature": 0, "max_tokens": 0},
        {"temperature": 0, "max_tokens": 129},
        {"temperature": 0, "max_tokens": True},
        {"temperature": 0, "max_tokens": 1.0},
        {"temperature": True, "max_tokens": 1},
        {"temperature": -1, "max_tokens": 1},
        {"temperature": 1.1, "max_tokens": 1},
        {"temperature": float("nan"), "max_tokens": 1},
        {"temperature": float("inf"), "max_tokens": 1},
        {"max_tokens": 1},
        {"temperature": 0, "max_tokens": 1, "backend": "remote"},
    ],
)
def test_generation_configuration_is_strict_and_bounded(monkeypatch, config):
    client, requests = backend(monkeypatch, Chunks([]))
    with pytest.raises(BackendError) as failure:
        generate(client, config=config)
    assert failure.value.code == "invalid_request"
    assert requests == []


@pytest.mark.parametrize(
    "wire",
    [
        b"not json\n",
        b'{"model":1,"model":2}\n',
        encoded(token("bad", model="other-model")),
        encoded(token("bad", done="false")),
        encoded(token(None)),
        encoded(token("\ud800")),
        b'{"done":NaN}\n',
        b'{"done":1e999}\n',
        encoded({"error": "synthetic runtime error"}),
    ],
)
def test_malformed_untrusted_frames_fail_closed(monkeypatch, wire):
    stream = Chunks([wire])
    client, _ = backend(monkeypatch, stream)
    with pytest.raises(BackendError) as failure:
        generate(client)
    assert failure.value.code == "backend_protocol"
    assert failure.value.receipt["observed_seconds"] >= 0
    assert stream.closed


@pytest.mark.parametrize("suffix", [encoded(done()), encoded(token("extra")), b"garbage"])
def test_frames_or_garbage_after_terminal_are_rejected(monkeypatch, suffix):
    client, _ = backend(monkeypatch, Chunks([encoded(token("visible"), done()) + suffix]))
    with pytest.raises(BackendError) as failure:
        generate(client)
    assert failure.value.code == "backend_protocol"
    assert failure.value.receipt["partial_text"] == "visible"


def test_missing_terminal_retains_actual_partial_text(monkeypatch):
    client, _ = backend(monkeypatch, Chunks([encoded(token("partial result"))]))
    with pytest.raises(BackendError) as failure:
        generate(client)
    assert failure.value.code == "backend_protocol"
    assert failure.value.receipt["partial_text"] == "partial result"


@pytest.mark.parametrize(
    "terminal,code",
    [
        (done(eval_count=33), "output_limit"),
        (done(eval_count=True), "output_limit"),
        (done(prompt_eval_count=2048), "context_limit"),
        (done(prompt_eval_count=None), "context_limit"),
        (done(done_reason="unknown"), "backend_protocol"),
        (done(load_duration=-1), "backend_protocol"),
        (done(total_duration=True), "backend_protocol"),
    ],
)
def test_terminal_metadata_is_validated(monkeypatch, terminal, code):
    client, _ = backend(monkeypatch, Chunks([encoded(token("partial"), terminal)]))
    with pytest.raises(BackendError) as failure:
        generate(client)
    assert failure.value.code == code


def test_unterminated_frame_and_total_response_have_independent_byte_limits(monkeypatch):
    for wire in (b"x" * 8193, b"\n" * 131073):
        client, _ = backend(monkeypatch, Chunks([wire]))
        with pytest.raises(BackendError) as failure:
            generate(client)
        assert failure.value.code == "backend_protocol"


def test_cumulative_output_bytes_are_bounded_before_yielding_overflow(monkeypatch):
    client, _ = backend(monkeypatch, Chunks([encoded(*[token("x" * 2000)] * 5, done())]))
    with pytest.raises(BackendError) as failure:
        generate(client)
    assert failure.value.code == "output_limit"
    assert len(failure.value.receipt["partial_text"]) == 8000 < MAX_OUTPUT_BYTES


def test_identity_is_verified_before_generation_and_is_defensive(monkeypatch):
    for version, digest, expected in [
        ("0.0.0", DIGEST, "runtime_mismatch"),
        (RUNTIME_VERSION, "b" * 64, "model_mismatch"),
        (RUNTIME_VERSION, None, "model_mismatch"),
    ]:
        client, requests = backend(monkeypatch, Chunks([]), version=version, digest=digest)
        with pytest.raises(BackendError) as failure:
            generate(client)
        assert failure.value.code == expected
        assert all(request.url.path != "/api/generate" for request in requests)
    client, _ = backend(monkeypatch, Chunks([]))
    identity = client.identity
    identity["model_id"] = "changed"
    assert client.identity["model_id"] != "changed"
    assert asyncio.run(client.health())["status"] == "ready"


def test_arbitrary_backend_model_and_unverified_startup_are_rejected(monkeypatch):
    monkeypatch.delenv("PROJECT100_OLLAMA_DIGEST", raising=False)
    with pytest.raises(BackendError, match="owned runtime wrapper"):
        LocalBackend()
    monkeypatch.setenv("PROJECT100_OLLAMA_DIGEST", DIGEST)
    for url in ("https://example.com", "http://localhost:11476", BASE_URL + "/", ""):
        with pytest.raises(BackendError, match="fixed loopback"):
            LocalBackend(base_url=url)
    with pytest.raises(BackendError, match="fixed loopback"):
        LocalBackend(model="another-model")


def test_redirects_and_ambient_proxy_are_never_followed(monkeypatch):
    monkeypatch.setenv("PROJECT100_OLLAMA_DIGEST", DIGEST)
    monkeypatch.setenv("HTTP_PROXY", "http://example.invalid:1")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(302, headers={"Location": "https://example.com/escape"})

    client = LocalBackend(transport=httpx.MockTransport(handler))
    with pytest.raises(BackendError) as failure:
        generate(client)
    assert failure.value.code == "backend_error"
    assert len(calls) == 1 and str(calls[0].url) == BASE_URL + "/api/version"


def test_stream_cancellation_and_absolute_deadline_close_upstream(monkeypatch):
    async def exercise(cancel):
        first = encoded(token("partial")).rstrip(b"\n").ljust(1023, b" ") + b"\n"
        wire = Chunks([first], wait=True)
        client, _ = backend(monkeypatch, wire)
        task = asyncio.create_task(
            client.generate(
                "Synthetic request.", CONFIG, time.monotonic() + (1 if cancel else 0.03)
            )
        )
        await wire.waiting.wait()
        if cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(BackendError) as failure:
                await task
            assert failure.value.code == "deadline"
            assert failure.value.receipt["partial_text"] == "partial"
        assert wire.closed

    asyncio.run(exercise(True))
    asyncio.run(exercise(False))


def test_first_token_is_yielded_before_a_blocked_second_network_chunk(monkeypatch):
    async def exercise():
        wire = Chunks([encoded(token("first"))], wait=True)
        client, _ = backend(monkeypatch, wire)
        stream = client.stream("Synthetic request.", CONFIG, time.monotonic() + 1)
        try:
            event = await asyncio.wait_for(anext(stream), timeout=0.1)
            assert event == {"type": "token", "text": "first"}
            assert not wire.waiting.is_set()
        finally:
            await stream.aclose()
        assert wire.closed

    asyncio.run(exercise())


def test_expired_invalid_or_unbounded_deadlines_do_not_open_network(monkeypatch):
    client, requests = backend(monkeypatch, Chunks([]))
    for deadline in (time.monotonic() - 1, float("inf"), True, time.monotonic() + 1000):
        with pytest.raises(BackendError):
            asyncio.run(client.generate("A request.", CONFIG, deadline))
    assert requests == []


def test_backend_connection_failure_is_structured(monkeypatch):
    monkeypatch.setenv("PROJECT100_OLLAMA_DIGEST", DIGEST)

    def handler(request):
        raise httpx.ConnectError("synthetic unavailable runtime", request=request)

    client = LocalBackend(transport=httpx.MockTransport(handler))
    with pytest.raises(BackendError) as failure:
        generate(client)
    assert failure.value.code == "backend_unavailable" and failure.value.status == 503
