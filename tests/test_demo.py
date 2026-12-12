"""Failure-path evidence and owned-process cleanup without model inference."""

import json

import pytest

from llmgateway import demo


def test_failed_demo_retains_partial_receipt_and_cleans_owned_resources(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    monkeypatch.setenv("PROJECT100_EVIDENCE_DIR", str(evidence))
    processes = []

    class Process:
        def __init__(self, *args, **kwargs):
            self.stopped = False
            assert "start_new_session" not in kwargs
            assert kwargs["pass_fds"]
            processes.append(self)

        def poll(self):
            return 0 if self.stopped else None

        def terminate(self):
            self.stopped = True

        def wait(self, timeout):
            return 0

    class Client:
        def __init__(self, **kwargs):
            assert kwargs["trust_env"] is False

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def get(self, *args, **kwargs):
            return type("Response", (), {"status_code": 200})()

    def failed_requests(client, result):
        result["calls"].append({"label": "cold", "status": 503, "response": {"error": "synthetic"}})
        raise RuntimeError("synthetic backend failure")

    monkeypatch.setattr(demo.subprocess, "Popen", Process)
    monkeypatch.setattr(demo.httpx, "Client", Client)
    monkeypatch.setattr(demo, "_requests", failed_requests)
    with pytest.raises(RuntimeError, match="synthetic backend failure"):
        demo.run_demo()
    saved = json.loads((evidence / "model-evaluation.json").read_text())
    assert saved["status"] == "FAIL"
    assert saved["calls"][0]["status"] == 503
    assert saved["error"]["message"] == "synthetic backend failure"
    assert all(
        saved["cleanup"][key]
        for key in ("gateway_process_exited", "gateway_port_closed", "temporary_files_removed")
    )
    assert processes[0].stopped
    assert not list(tmp_path.glob("gateway-demo-*"))
