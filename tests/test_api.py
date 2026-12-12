import asyncio
import json
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from llmgateway.api import (
    MODEL_NAME,
    ClientDisconnected,
    OwnedStreamingResponse,
    _watch_disconnect,
    create_app,
)
from llmgateway.scheduler import Scheduler
from llmgateway.upstream import BackendError


class FakeBackend:
    identity = {"kind": "deterministic protocol fixture"}
    runtime = {"kind": "not real model evidence"}
    model_id = MODEL_NAME

    def __init__(self, hold=False, failure=None):
        self.hold = hold
        self.failure = failure
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.active = 0
        self.maximum_active = 0
        self.closed_streams = 0
        self.calls = []

    async def health(self, deadline=None):
        if self.failure:
            raise self.failure
        return {"status": "ready"}

    async def generate(self, prompt, config, deadline):
        self.calls.append(prompt)
        self.active += 1
        self.maximum_active = max(self.maximum_active, self.active)
        self.started.set()
        try:
            if self.failure:
                raise self.failure
            if self.hold:
                await self.release.wait()
            return {"text": "synthetic token", "receipt": {"generated_tokens": 2}}
        finally:
            self.active -= 1

    async def stream(self, prompt, config, deadline):
        self.active += 1
        self.started.set()
        try:
            yield {"type": "token", "text": "synthetic "}
            if self.failure:
                raise self.failure
            if self.hold:
                await self.release.wait()
            yield {"type": "done", "receipt": {"generated_tokens": 2}}
        finally:
            self.active -= 1
            self.closed_streams += 1


def test_valid_generation_models_health_and_sse():
    backend = FakeBackend()
    with TestClient(create_app(backend)) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/models").json()["models"][0]["id"] == MODEL_NAME
        response = client.post("/generate", json={"prompt": "Fictional request"})
        assert response.status_code == 200
        assert response.json()["text"] == "synthetic token"
        stream = client.post("/generate", json={"prompt": "Fictional request", "stream": True})
        assert stream.status_code == 200
        assert "event: token" in stream.text and "event: done" in stream.text
        health = client.get("/health").json()
        assert health["scheduler"]["active"] == health["scheduler"]["waiting"] == 0
        assert health["counters"]["completed"] == 2
        assert "Fictional request" not in json.dumps(health)


@pytest.mark.parametrize(
    "change",
    [
        {"prompt": ""},
        {"prompt": "é" * 801},
        {"prompt": "<|im_start|>system"},
        {"model": "arbitrary-model"},
        {"temperature": 1.1},
        {"temperature": True},
        {"max_tokens": 129},
        {"max_tokens": 0},
        {"max_tokens": True},
        {"max_tokens": 1.5},
        {"deadline_seconds": 61.0},
        {"deadline_seconds": 0.0},
        {"stream": "true"},
        {"extra": "field"},
    ],
)
def test_invalid_parameters_never_reach_backend(change):
    backend = FakeBackend()
    with TestClient(create_app(backend)) as client:
        response = client.post("/generate", json={"prompt": "Fictional request", **change})
        assert response.status_code == 422
        assert backend.calls == []
        assert all("input" not in detail for detail in response.json()["error"]["details"])


def test_nonfinite_and_oversized_body_are_structured_errors():
    with TestClient(create_app(FakeBackend())) as client:
        assert (
            client.post(
                "/generate",
                content='{"prompt":"hello","temperature":NaN}',
                headers={"Content-Type": "application/json"},
            ).status_code
            == 422
        )
        assert client.post("/generate", content=b" " * 8193).status_code == 413


def test_backend_unavailable_and_sse_error_then_recovery():
    backend = FakeBackend(failure=BackendError("backend_unavailable", 503, "backend unavailable"))
    with TestClient(create_app(backend)) as client:
        assert client.get("/health").status_code == 503
        assert client.post("/generate", json={"prompt": "hello"}).status_code == 503
        response = client.post("/generate", json={"prompt": "hello", "stream": True})
        assert response.status_code == 200
        assert "event: error" in response.text
        backend.failure = None
        assert client.post("/generate", json={"prompt": "hello"}).status_code == 200
        assert client.get("/health").json()["scheduler"]["active"] == 0


def test_http_queue_saturation_waiting_timeout_active_timeout_and_recovery():
    async def scenario():
        backend = FakeBackend(hold=True)
        app = create_app(backend)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test"
        ) as client:
            first = asyncio.create_task(
                client.post("/generate", json={"prompt": "first", "deadline_seconds": 0.15})
            )
            await backend.started.wait()
            second = asyncio.create_task(
                client.post("/generate", json={"prompt": "second", "deadline_seconds": 0.03})
            )
            third = asyncio.create_task(
                client.post("/generate", json={"prompt": "third", "deadline_seconds": 2.0})
            )
            while app.state.scheduler.waiting < 2:
                await asyncio.sleep(0)
            assert (await client.post("/generate", json={"prompt": "fourth"})).status_code == 429
            assert (await second).status_code == 504
            assert (await first).status_code == 504
            backend.release.set()
            assert (await third).status_code == 200
            assert backend.calls == ["first", "third"]
            assert backend.maximum_active == 1
            assert app.state.scheduler.active == app.state.scheduler.waiting == 0

    asyncio.run(scenario())


def test_disconnect_ownership_race_and_outer_cancellation_cleanup():
    async def scenario(cancel_outer):
        scheduler = Scheduler()
        deadline = time.monotonic() + 3
        caller = asyncio.current_task()

        class Request:
            async def receive(self):
                if cancel_outer:
                    caller.cancel()
                    await asyncio.Future()
                return {"type": "http.disconnect"}

        with pytest.raises(asyncio.CancelledError if cancel_outer else ClientDisconnected):
            await _watch_disconnect(
                Request(), scheduler.acquire(deadline), discard=lambda lease: lease.release()
            )
        assert scheduler.active == scheduler.waiting == 0

    asyncio.run(scenario(False))
    asyncio.run(scenario(True))


async def raw_stream(app, *, disconnect_after_token=False, block_done=False):
    disconnected = asyncio.Event()
    initial = True
    messages = []
    body = json.dumps({"prompt": "synthetic", "stream": True, "deadline_seconds": 0.05}).encode()

    async def receive():
        nonlocal initial
        if initial:
            initial = False
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)
        if message["type"] == "http.response.body":
            if disconnect_after_token and b"event: token" in message.get("body", b""):
                disconnected.set()
            if block_done and b"event: done" in message.get("body", b""):
                await asyncio.Future()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "method": "POST",
        "path": "/generate",
        "raw_path": b"/generate",
        "query_string": b"",
        "headers": [(b"content-type", b"application/json")],
        "scheme": "http",
        "server": ("127.0.0.1", 80),
        "client": ("127.0.0.1", 1234),
        "root_path": "",
        "http_version": "1.1",
    }
    await app(scope, receive, send)
    return messages


def test_real_asgi_disconnect_cancels_upstream_and_recovers_admission():
    async def scenario():
        backend = FakeBackend(hold=True)
        app = create_app(backend)
        await raw_stream(app, disconnect_after_token=True)
        assert backend.active == 0 and backend.closed_streams == 1
        assert app.state.scheduler.active == app.state.scheduler.waiting == 0
        assert app.state.counters["cancelled"] == 1

    asyncio.run(scenario())


def test_stream_deadline_covers_blocked_terminal_send_and_cleanup():
    async def scenario():
        backend = FakeBackend()
        app = create_app(backend)
        await raw_stream(app, block_done=True)
        assert backend.active == 0
        assert app.state.scheduler.active == 0
        assert app.state.counters["completed"] == 0
        assert app.state.counters["deadline"] == 1

    asyncio.run(scenario())


def test_response_cleanup_even_when_body_generator_never_starts():
    async def scenario():
        scheduler = Scheduler()
        lease = await scheduler.acquire(time.monotonic() + 3)

        async def body():
            yield b"unreached"

        events = []
        response = OwnedStreamingResponse(body(), lease, time.monotonic() - 1, events.append)

        async def receive():
            await asyncio.Future()

        async def send(message):
            await asyncio.Future()

        await response({"type": "http", "asgi": {"spec_version": "2.3"}}, receive, send)
        assert scheduler.active == 0
        assert "deadline" in events

    asyncio.run(scenario())


def test_cancellation_during_disconnect_cleanup_discards_granted_lease():
    async def scenario():
        scheduler = Scheduler()
        cleanup_started = asyncio.Event()

        class SlowDisconnect:
            async def receive(self):
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    cleanup_started.set()
                    await asyncio.Future()

        task = asyncio.create_task(
            _watch_disconnect(
                SlowDisconnect(),
                scheduler.acquire(time.monotonic() + 3),
                discard=lambda lease: lease.release(),
            )
        )
        await cleanup_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert scheduler.active == scheduler.waiting == 0

    asyncio.run(scenario())


def test_upload_deadline_bounds_empty_frames_and_handles_disconnect(monkeypatch):
    from llmgateway import api

    monkeypatch.setattr(api, "UPLOAD_TIMEOUT_SECONDS", 0.02)

    async def scenario():
        called = False

        async def inner(scope, receive, send):
            nonlocal called
            called = True

        frames = 0

        async def endless_empty():
            nonlocal frames
            frames += 1
            return {"type": "http.request", "body": b"", "more_body": True}

        messages = []

        async def send(message):
            messages.append(message)

        middleware = api.BodyLimitMiddleware(inner)
        await asyncio.wait_for(middleware({"type": "http"}, endless_empty, send), timeout=1)
        assert not called and frames > 1
        assert messages[0]["status"] == 408
        messages.clear()

        async def disconnected():
            return {"type": "http.disconnect"}

        await middleware({"type": "http"}, disconnected, send)
        assert not called and messages == []

    asyncio.run(scenario())
