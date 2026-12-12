"""Real HTTP cold/warm and SSE requests with retained partial evidence and cleanup."""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx


def _sse_events(lines):
    event, data = None, None
    for line in lines:
        if line.startswith("event: "):
            event = line[7:]
        elif line.startswith("data: "):
            data = json.loads(line[6:])
        elif line == "" and event is not None:
            yield {"event": event, "data": data}
            event, data = None, None


def _save_evidence(result):
    evidence_dir = os.getenv("PROJECT100_EVIDENCE_DIR")
    if evidence_dir:
        directory = Path(evidence_dir)
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError("evidence directory must be an existing nonsymlink directory")
        (directory / "model-evaluation.json").write_text(json.dumps(result, indent=2) + "\n")


def _requests(client, result):
    from .runtime import observe_model_for_demo, unload_for_demo

    result["models"] = client.get("/models").json()
    result["cold_state_preparation"] = unload_for_demo()
    for label, prompt in [
        ("cold", "Write exactly three words about a blue robot."),
        ("warm", "Write exactly three words about a green robot."),
    ]:
        row = {
            "label": label,
            "synthetic_prompt": prompt,
            "loaded_state_before": observe_model_for_demo(),
        }
        result["calls"].append(row)
        started = time.perf_counter()
        try:
            response = client.post(
                "/generate", json={"prompt": prompt, "max_tokens": 16, "deadline_seconds": 30.0}
            )
            row["status"] = response.status_code
            row["response"] = response.json()
            response.raise_for_status()
            if not row["response"]["text"]:
                raise RuntimeError("real generation returned no text")
        finally:
            row["observed_http_seconds"] = time.perf_counter() - started
    row = {
        "label": "stream",
        "synthetic_prompt": "Count from one to five.",
        "loaded_state_before": observe_model_for_demo(),
        "events": [],
    }
    result["calls"].append(row)
    started = time.perf_counter()
    try:
        with client.stream(
            "POST",
            "/generate",
            json={
                "prompt": row["synthetic_prompt"],
                "max_tokens": 24,
                "deadline_seconds": 30.0,
                "stream": True,
            },
        ) as response:
            row["status"] = response.status_code
            response.raise_for_status()
            for event in _sse_events(response.iter_lines()):
                row["events"].append(event)
                if (
                    event["event"] == "token"
                    and event["data"]["text"]
                    and "time_to_first_text_seconds" not in row
                ):
                    row["time_to_first_text_seconds"] = time.perf_counter() - started
        events = row["events"]
        if (
            not events
            or events[-1]["event"] != "done"
            or any(event["event"] == "error" for event in events)
        ):
            raise RuntimeError("actual SSE stream did not complete successfully")
        row["text"] = "".join(
            event["data"]["text"] for event in events if event["event"] == "token"
        )
        if not row["text"]:
            raise RuntimeError("actual SSE stream emitted no text")
    finally:
        row["observed_http_seconds"] = time.perf_counter() - started
    result["final_health"] = client.get("/health").json()
    assert result["final_health"]["scheduler"]["active"] == 0
    assert result["final_health"]["scheduler"]["waiting"] == 0


def run_demo() -> dict:
    result = {
        "kind": "actual independent model runtime through real loopback HTTP",
        "status": "RUNNING",
        "calls": [],
    }
    port = process = temporary = None
    failure = None
    try:
        with tempfile.TemporaryDirectory(prefix="gateway-demo-", dir=Path.cwd()) as temporary:
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listener.listen(32)
                port = listener.getsockname()[1]
                with (Path(temporary) / "gateway.log").open("wb") as logs:
                    process = subprocess.Popen(
                        [
                            sys.executable,
                            "-m",
                            "llmgateway",
                            "serve",
                            "--fd",
                            str(listener.fileno()),
                        ],
                        pass_fds=(listener.fileno(),),
                        cwd=Path(__file__).resolve().parents[1],
                        stdout=logs,
                        stderr=subprocess.STDOUT,
                    )
                    try:
                        with httpx.Client(
                            base_url=f"http://127.0.0.1:{port}",
                            trust_env=False,
                            follow_redirects=False,
                            timeout=40,
                        ) as client:
                            ready_by = time.monotonic() + 20
                            while True:
                                try:
                                    response = client.get("/health", timeout=1)
                                    if response.status_code == 200:
                                        break
                                except httpx.HTTPError:
                                    pass
                                if process.poll() is not None or time.monotonic() > ready_by:
                                    raise RuntimeError("owned gateway did not become ready")
                                time.sleep(0.05)
                            _requests(client, result)
                    finally:
                        process.terminate()
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=5)
        result["status"] = "PASS"
    except BaseException as error:
        result["status"] = "FAIL"
        result["error"] = {"type": type(error).__name__, "message": str(error)[:500]}
        failure = error
    finally:
        port_closed = True
        if port is not None:
            with socket.socket() as probe:
                probe.settimeout(1)
                port_closed = probe.connect_ex(("127.0.0.1", port)) != 0
        result["cleanup"] = {
            "gateway_process_exited": process is None or process.poll() is not None,
            "gateway_port_closed": port_closed,
            "temporary_files_removed": temporary is None or not Path(temporary).exists(),
            "backend_runtime": "explicit wrapper owns backend and records shutdown",
        }
        if not all(
            result["cleanup"][key]
            for key in ("gateway_process_exited", "gateway_port_closed", "temporary_files_removed")
        ):
            result["status"] = "FAIL"
            failure = failure or RuntimeError("gateway cleanup did not complete")
        _save_evidence(result)
    if failure is not None:
        raise failure
    return result
