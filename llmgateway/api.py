"""Validated local generation API with bounded admission and streaming cleanup."""

import asyncio
import json
import time
from collections import Counter
from contextlib import suppress

import anyio
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.responses import JSONResponse, StreamingResponse

from .scheduler import QueueFull, Scheduler
from .upstream import BackendError, LocalBackend

MODEL_NAME = "project100-qwen076:latest"
MAX_BODY_BYTES = 8192
UPLOAD_TIMEOUT_SECONDS = 5.0


class GenerationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)
    model: str = MODEL_NAME
    prompt: str = Field(min_length=1, max_length=1600)
    temperature: float = Field(default=0.0, ge=0, le=1)
    max_tokens: int = Field(default=64, ge=1, le=128)
    deadline_seconds: float = Field(default=30.0, gt=0, le=60)
    stream: bool = False

    @field_validator("model")
    @classmethod
    def allowlisted_model(cls, value):
        if value != MODEL_NAME:
            raise ValueError("model is not allowlisted")
        return value

    @field_validator("prompt")
    @classmethod
    def bounded_prompt(cls, value):
        if not value.strip() or len(value.encode("utf-8")) > 1600:
            raise ValueError("prompt must contain 1–1600 nonblank UTF-8 bytes")
        if any(marker in value for marker in ("<|im_start|>", "<|im_end|>", "<|endoftext|>")):
            raise ValueError("prompt contains reserved model framing markers")
        return value


class BodyLimitMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        body = bytearray()
        try:
            async with asyncio.timeout(UPLOAD_TIMEOUT_SECONDS):
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    chunk = message.get("body", b"")
                    if len(body) + len(chunk) > MAX_BODY_BYTES:
                        await _error(413, "body_limit", "request body exceeds 8192 bytes")(
                            scope, receive, send
                        )
                        return
                    body.extend(chunk)
                    if not message.get("more_body", False):
                        break
                    # Empty frames consume no memory and cannot starve the upload deadline.
                    await asyncio.sleep(0)
        except TimeoutError:
            await _error(408, "upload_deadline", "request body was not received within 5 seconds")(
                scope, receive, send
            )
            return
        delivered = False

        async def replay():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": bytes(body), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


def _error(status, code, message):
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status)


def _sse(event, payload):
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n".encode()


class ClientDisconnected(Exception):
    pass


async def _disconnect(request):
    while True:
        if (await request.receive())["type"] == "http.disconnect":
            return


async def _watch_disconnect(request, operation, discard=None):
    work = asyncio.create_task(operation)
    disconnected = asyncio.create_task(_disconnect(request))
    selected = False
    try:
        done, _ = await asyncio.wait({work, disconnected}, return_when=asyncio.FIRST_COMPLETED)
        if disconnected in done:
            raise ClientDisconnected
        result = await work
        selected = True
    finally:
        disconnected.cancel()
        if not work.done():
            work.cancel()
        try:
            await asyncio.gather(work, disconnected, return_exceptions=True)
        except BaseException:
            selected = False
            raise
        finally:
            if not selected and discard is not None and work.done() and not work.cancelled():
                with suppress(Exception):
                    discard(work.result())
    # Ownership transfers only after all awaited cleanup has completed.
    return result


async def _close(iterator):
    # Starlette may cancel its streaming task group repeatedly. Shield bounded
    # cleanup so HTTP response contexts close before releasing admission.
    with anyio.CancelScope(shield=True):
        with suppress(TimeoutError, RuntimeError):
            async with asyncio.timeout(1):
                await iterator.aclose()


class OwnedStreamingResponse(StreamingResponse):
    def __init__(self, content, lease, deadline, finish):
        super().__init__(
            content,
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
        )
        self.lease = lease
        self.deadline = deadline
        self.finish = finish

    async def __call__(self, scope, receive, send):
        try:
            # Includes ASGI send backpressure, not merely upstream reads.
            async with asyncio.timeout_at(self.deadline):
                await super().__call__(scope, receive, send)
        except TimeoutError:
            self.finish("deadline")
            with suppress(TimeoutError, OSError):
                async with asyncio.timeout(0.1):
                    await send(
                        {
                            "type": "http.response.body",
                            "body": _sse(
                                "error",
                                {
                                    "error": {
                                        "code": "deadline",
                                        "message": "request deadline exceeded",
                                    }
                                },
                            ),
                            "more_body": False,
                        }
                    )
        finally:
            await _close(self.body_iterator)
            self.lease.release()
            self.finish("deadline" if time.monotonic() >= self.deadline else "cancelled")


def create_app(backend=None) -> FastAPI:
    backend = backend or LocalBackend()
    scheduler = Scheduler()
    counters = Counter()
    latencies = {"total_seconds": 0.0, "maximum_seconds": 0.0, "observations": 0}
    app = FastAPI(title="Local LLM Inference Gateway", version="1.0.0")
    app.add_middleware(BodyLimitMiddleware)
    app.state.scheduler = scheduler
    app.state.counters = counters

    def finish_request(started, state):
        finished = False

        def finish(outcome):
            nonlocal finished
            if finished:
                return
            finished = True
            counters[outcome] += 1
            elapsed = time.monotonic() - started
            latencies["observations"] += 1
            latencies["total_seconds"] += elapsed
            latencies["maximum_seconds"] = max(latencies["maximum_seconds"], elapsed)
            state["finished"] = True

        return finish

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_request, error):
        # Never echo raw prompt/input values or non-finite JSON values in errors.
        details = [
            {
                "type": str(item["type"])[:80],
                "loc": [str(value)[:80] for value in item["loc"]],
                "msg": str(item["msg"])[:200],
            }
            for item in error.errors()
        ]
        return JSONResponse({"error": {"code": "validation", "details": details}}, status_code=422)

    @app.get("/models")
    async def models():
        return {
            "models": [{"id": MODEL_NAME, "identity": backend.identity, "runtime": backend.runtime}]
        }

    @app.get("/health")
    async def health():
        try:
            upstream = await backend.health(deadline=time.monotonic() + 3)
            status, code = "ready", 200
        except BackendError as error:
            upstream = {"status": "unavailable", "code": error.code}
            status, code = "degraded", 503
        return JSONResponse(
            {
                "status": status,
                "upstream": upstream,
                "scheduler": scheduler.snapshot(),
                "counters": dict(counters),
                "latency": latencies,
            },
            status_code=code,
        )

    @app.post("/generate")
    async def generate(request: Request, body: GenerationRequest):
        started = time.monotonic()
        deadline = started + body.deadline_seconds
        counters["received"] += 1
        state = {}
        finish = finish_request(started, state)
        config = {"temperature": body.temperature, "max_tokens": body.max_tokens}

        async def run_nonstream():
            async with asyncio.timeout_at(deadline):
                lease = await scheduler.acquire(deadline)
                queue_seconds = time.monotonic() - started
                try:
                    result = await backend.generate(body.prompt, config, deadline)
                    return {
                        "model": MODEL_NAME,
                        "text": result["text"],
                        "receipt": result["receipt"],
                        "gateway": {
                            "queue_seconds": queue_seconds,
                            "elapsed_seconds": time.monotonic() - started,
                        },
                    }
                finally:
                    lease.release()

        try:
            if not body.stream:
                result = await _watch_disconnect(request, run_nonstream())
                finish("completed")
                return result
            lease = await _watch_disconnect(
                request, scheduler.acquire(deadline), discard=lambda owned: owned.release()
            )
            queue_seconds = time.monotonic() - started

            async def events():
                upstream = backend.stream(body.prompt, config, deadline)
                terminal = False
                try:
                    async with asyncio.timeout_at(deadline):
                        async for event in upstream:
                            if event["type"] == "token":
                                yield _sse("token", {"text": event["text"]})
                            elif event["type"] == "done":
                                terminal = True
                                yield _sse(
                                    "done",
                                    {
                                        "model": MODEL_NAME,
                                        "receipt": event["receipt"],
                                        "gateway": {
                                            "queue_seconds": queue_seconds,
                                            "elapsed_seconds": time.monotonic() - started,
                                        },
                                    },
                                )
                                finish("completed")
                        if not terminal:
                            raise BackendError("protocol", 503, "upstream ended without completion")
                except TimeoutError:
                    finish("deadline")
                    yield _sse(
                        "error",
                        {"error": {"code": "deadline", "message": "request deadline exceeded"}},
                    )
                except BackendError as error:
                    finish("deadline" if error.status == 504 else "backend_error")
                    yield _sse("error", {"error": {"code": error.code, "message": str(error)}})
                except asyncio.CancelledError:
                    finish("deadline" if time.monotonic() >= deadline else "cancelled")
                    raise
                finally:
                    await _close(upstream)
                    lease.release()

            return OwnedStreamingResponse(events(), lease, deadline, finish)
        except QueueFull:
            finish("overload")
            return _error(
                429, "overload", "one active request and two waiting requests are already admitted"
            )
        except TimeoutError:
            finish("deadline")
            return _error(504, "deadline", "request deadline exceeded")
        except BackendError as error:
            finish("deadline" if error.status == 504 else "backend_error")
            return _error(error.status, error.code, str(error))
        except ClientDisconnected:
            finish("cancelled")
            return _error(499, "client_disconnected", "client disconnected")
        except asyncio.CancelledError:
            finish("deadline" if time.monotonic() >= deadline else "cancelled")
            raise

    return app
