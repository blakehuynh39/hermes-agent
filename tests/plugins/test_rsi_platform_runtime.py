"""Behavior tests for the RSI execution-envelope runtime plugin."""

from __future__ import annotations

import hashlib
import json

import pytest

from plugins import rsi_platform_runtime as runtime


def _write_context(path, *, execution_id="hexec-1"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "execution_id": execution_id,
                "operation_id": "op-1",
                "trace_id": "trace-1",
                "workflow_id": "wf-1",
                "hermes_session_id": "rsi-prod-conversation-1",
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )


def _install_runtime_env(monkeypatch, context_path, envelope_path, *, execution_id="hexec-1"):
    monkeypatch.setenv("RSI_RUNTIME_CONTEXT_PATH", str(context_path))
    monkeypatch.setenv("RSI_RUNTIME_ENVELOPE_PATH", str(envelope_path))
    monkeypatch.setenv("RSI_EXECUTION_ID", execution_id)
    monkeypatch.setenv("RSI_OPERATION_ID", "op-1")
    monkeypatch.setenv("RSI_TRACE_ID", "trace-1")
    monkeypatch.setenv("RSI_WORKFLOW_ID", "wf-1")


def test_platform_runtime_writes_execution_scoped_redacted_envelope(tmp_path, monkeypatch):
    context_path = tmp_path / "rsi_runtime" / "context" / "executions" / "hexec-1.json"
    envelope_path = tmp_path / "rsi_runtime" / "envelopes" / "hexec-1.json"
    _write_context(context_path)
    _install_runtime_env(monkeypatch, context_path, envelope_path)
    runtime._STATE_BY_EXECUTION.clear()

    runtime.post_tool_call(
        tool_name="send_message",
        args={"message": "Final reply", "api_key": "should-not-leak"},
        result=json.dumps(
            {
                "success": True,
                "platform": "slack",
                "chat_id": "C123456789",
                "thread_id": "171000001.000100",
                "message_id": "171000001.000200",
                "message_link": "https://slack.example/messages/171000001.000200",
                "idempotency_key": "idem-send-1",
            },
            sort_keys=True,
        ),
        tool_call_id="call-send-1",
        duration_ms=12,
    )
    runtime.post_llm_call("Final reply with sk-secret-openrouter")

    envelope = json.loads(envelope_path.read_text(encoding="utf-8"))
    assert envelope["contract_version"] == "execution-envelope/v1"
    assert envelope["producer"] == "rsi_platform_runtime"
    assert envelope["execution_id"] == "hexec-1"
    assert envelope["operation_id"] == "op-1"
    assert envelope["trace_id"] == "trace-1"
    assert envelope["workflow_id"] == "wf-1"
    assert envelope["final_response"] == "Final reply with [redacted]"
    assert envelope["ledger_events"][0]["kind"] == "tool.call.completed"
    assert envelope["ledger_events"][0]["payload"]["args"]["api_key"] == "[redacted]"
    assert envelope["deliveries"][0]["send_status"] == "posted"
    assert envelope["deliveries"][0]["idempotency_key"] == "idem-send-1"
    assert not list(envelope_path.parent.glob("*.tmp"))


def test_platform_runtime_rejects_mismatched_execution_context(tmp_path, monkeypatch):
    context_path = tmp_path / "rsi_runtime" / "context" / "executions" / "hexec-1.json"
    envelope_path = tmp_path / "rsi_runtime" / "envelopes" / "hexec-1.json"
    _write_context(context_path, execution_id="hexec-other")
    _install_runtime_env(monkeypatch, context_path, envelope_path)
    runtime._STATE_BY_EXECUTION.clear()

    with pytest.raises(RuntimeError, match="execution_id mismatch"):
        runtime.post_llm_call("Final reply")

    assert not envelope_path.exists()


@pytest.fixture()
def runtime_files(tmp_path, monkeypatch):
    ids = {
        "execution_id": "execution-42",
        "operation_id": "operation-42",
        "trace_id": "trace-42",
        "workflow_id": "workflow-42",
    }
    context_path = tmp_path / "context.json"
    envelope_path = tmp_path / "envelope.json"
    context_path.write_text(
        json.dumps({**ids, "hermes_session_id": "session-42"}),
        encoding="utf-8",
    )
    for key, value in ids.items():
        monkeypatch.setenv(f"RSI_{key.upper()}", value)
    monkeypatch.setenv("RSI_RUNTIME_CONTEXT_PATH", str(context_path))
    monkeypatch.setenv("RSI_RUNTIME_ENVELOPE_PATH", str(envelope_path))
    runtime._STATE_BY_EXECUTION.clear()
    yield envelope_path
    runtime._STATE_BY_EXECUTION.clear()


def test_capabilities_advertise_typed_completion_receipts():
    payload = json.loads(runtime._capabilities_handler())

    assert payload["capabilities"]["typed_completion_receipts_supported"] is True


def test_review_commit_receipt_and_opaque_bodies_are_enveloped(runtime_files):
    report = "# Review\n\nUnicode: λ\nsecret-like: sk-example-should-never-leak"
    github_body = "Blocking finding: do not serialize this authored body."
    model_final_prose = "# Model review\n\nDo not serialize model final prose."
    report_sha = hashlib.sha256(report.encode("utf-8")).hexdigest()
    github_sha = hashlib.sha256(github_body.encode("utf-8")).hexdigest()
    receipt = {
        "kind": "review_batch_commit",
        "scope_id": "review-batch:42",
        "receipt_id": "receipt-42",
        "report_artifact_id": "prreviewreport:42",
        "report_sha256": report_sha,
    }

    runtime.post_tool_call(
        tool_name="rsi_review_submit",
        tool_call_id="commit-call-42",
        args={
            "batch_version": 1,
            "report_markdown": report,
            "decisions": [
                {
                    "target_id": "target-1",
                    "github_body_markdown": github_body,
                }
            ],
        },
        result=json.dumps({"status": "ok", "completion_receipt": receipt}),
        duration_ms=17,
    )
    runtime.post_llm_call(
        model_final_prose,
        required_final_tool_receipt=receipt,
    )

    raw_envelope = runtime_files.read_text(encoding="utf-8")
    assert "sk-example-should-never-leak" not in raw_envelope
    assert github_body not in raw_envelope
    assert "Do not serialize model final prose." not in raw_envelope

    envelope = json.loads(raw_envelope)
    assert envelope["final_response"] == "Committed."
    assert envelope["required_final_tool_receipt"] == receipt
    assert envelope["completion"]["required_final_tool_receipt"] == receipt
    assert envelope["completion_receipt"] == receipt
    assert envelope["completion_receipts"] == [
        {
            "tool_name": "rsi_review_submit",
            "tool_call_id": "commit-call-42",
            "receipt": receipt,
        }
    ]

    args = envelope["ledger_events"][0]["payload"]["args"]
    assert args["report_markdown"] == {
        "opaque": True,
        "byte_count": len(report.encode("utf-8")),
        "sha256": report_sha,
        "media_type": "text/markdown",
        "artifact_ref": "prreviewreport:42",
    }
    assert args["decisions"][0]["github_body_markdown"] == {
        "opaque": True,
        "byte_count": len(github_body.encode("utf-8")),
        "sha256": github_sha,
        "media_type": "text/markdown",
    }
    assert envelope["artifacts"] == [
        {
            "kind": "report",
            "artifact_id": "prreviewreport:42",
            "artifact_ref": "prreviewreport:42",
            "media_type": "text/markdown",
            "share_status": "platform_managed",
            "sha256": report_sha,
        }
    ]
