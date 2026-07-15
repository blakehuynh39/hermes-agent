"""Behavior tests for the RSI execution-envelope runtime plugin."""

from __future__ import annotations

import hashlib
import json
import types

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
    assert payload["capabilities"]["trusted_review_batch_broker_supported"] is True
    assert payload["capabilities"]["root_only_review_commit_tool"] is True


def _install_review_broker(
    monkeypatch,
    *,
    available=True,
    validate=True,
    response=None,
    status_code=200,
):
    captured = {}
    package = types.ModuleType("rsi_runner")
    package.__path__ = []
    broker = types.ModuleType("rsi_runner.review_capability")

    def validate_review_context(context, *, root_session_id):
        captured["validated_context"] = context
        captured["validated_root_session_id"] = root_session_id
        return validate

    def request_review_commit(args, *, task_id, root_session_id):
        captured["args"] = args
        captured["task_id"] = task_id
        captured["root_session_id"] = root_session_id
        return status_code, dict(response or {})

    broker.validate_review_context = validate_review_context
    broker.request_review_commit = request_review_commit
    broker.trusted_review_capability_available = lambda: available
    package.review_capability = broker
    monkeypatch.setitem(__import__("sys").modules, "rsi_runner", package)
    monkeypatch.setitem(
        __import__("sys").modules, "rsi_runner.review_capability", broker
    )
    return captured


def _write_review_context(path):
    path.write_text(
        json.dumps(
            {
                "execution_id": "execution-42",
                "operation_id": "operation-42",
                "trace_id": "trace-42",
                "workflow_id": "workflow-42",
                "hermes_session_id": "session-42",
                "review_batch_id": "batch-42",
                "completion_scope_id": "review-batch:42",
                "review_batch_version": 7,
            }
        ),
        encoding="utf-8",
    )


def test_review_submit_schema_is_closed_and_root_tool_is_registered(monkeypatch):
    registered = {}

    class Context:
        def register_hook(self, *_args, **_kwargs):
            pass

        def register_tool(self, **kwargs):
            registered[kwargs["name"]] = kwargs

    runtime.register(Context())

    tool = registered["rsi_review_submit"]
    assert tool["toolset"] == "rsi-review"
    assert tool["handler"] is runtime._review_submit_handler
    assert tool["check_fn"] is runtime._review_submit_available
    parameters = tool["schema"]["parameters"]
    assert parameters["additionalProperties"] is False
    decision = parameters["properties"]["decisions"]["items"]
    finding = decision["properties"]["findings"]["items"]
    assert decision["additionalProperties"] is False
    assert finding["additionalProperties"] is False
    assert decision["properties"]["recommendation"]["enum"] == [
        "approve",
        "changes_required",
        "comment_only",
        "blocked",
    ]


def test_review_submit_uses_trusted_broker_with_exact_args(runtime_files, monkeypatch):
    context_path = runtime_files.parent / "context.json"
    _write_review_context(context_path)
    receipt = {
        "kind": "review_batch_commit",
        "scope_id": "review-batch:42",
        "receipt_id": "receipt-42",
        "report_artifact_id": "review-report:42",
        "report_sha256": "a" * 64,
    }
    captured = _install_review_broker(
        monkeypatch,
        response={"status": "ok", "completion_receipt": receipt},
    )
    monkeypatch.setenv("RSI_NATIVE_TOOLS_EXECUTION_TOKEN", "must-not-be-read")
    args = {
        "batch_version": 7,
        "report_markdown": "# Exact report\n\nλ and ```json\n{}\n```",
        "decisions": [
            {
                "target_id": "target-1",
                "observed_head_sha": "a" * 40,
                "recommendation": "approve",
                "full_diff_reviewed": True,
                "findings": [],
                "github_body_markdown": "Exact GitHub body",
            }
        ],
    }

    assert runtime._review_submit_available() is True
    result = json.loads(
        runtime._review_submit_handler(args, task_id="session-42")
    )

    assert captured["args"] is args
    assert captured["task_id"] == "session-42"
    assert captured["root_session_id"] == "session-42"
    assert captured["validated_context"]["review_batch_id"] == "batch-42"
    assert result == {
        "status": "ok",
        "status_code": 200,
        "completion_receipt": receipt,
    }


def test_review_submit_rejects_child_and_invalid_signed_context(
    runtime_files, monkeypatch
):
    context_path = runtime_files.parent / "context.json"
    _write_review_context(context_path)
    captured = _install_review_broker(
        monkeypatch,
        response={"status": "ok", "completion_receipt": {}},
    )

    child_result = json.loads(
        runtime._review_submit_handler(
            {"report_markdown": "never forwarded"},
            task_id="delegated-child",
        )
    )
    assert child_result["status"] == "error"
    assert "root coordinator" in child_result["error"]
    assert "args" not in captured

    captured = _install_review_broker(monkeypatch, validate=False)
    assert runtime._review_submit_available() is False
    invalid_result = json.loads(
        runtime._review_submit_handler(
            {"report_markdown": "never forwarded"},
            task_id="session-42",
        )
    )
    assert invalid_result["status"] == "error"
    assert "context is unavailable" in invalid_result["error"]
    assert "args" not in captured

    _install_review_broker(monkeypatch, available=False)
    assert runtime._review_submit_available() is False


def test_review_submit_unavailable_without_trusted_broker(runtime_files, monkeypatch):
    context_path = runtime_files.parent / "context.json"
    _write_review_context(context_path)
    original_import = runtime.importlib.import_module

    def deny_broker(name, *args, **kwargs):
        if name == "rsi_runner.review_capability":
            raise ModuleNotFoundError(name)
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(runtime.importlib, "import_module", deny_broker)
    assert runtime._review_submit_available() is False


def test_review_submit_sanitizes_rejected_broker_response(runtime_files, monkeypatch):
    context_path = runtime_files.parent / "context.json"
    _write_review_context(context_path)
    sentinel = "AUTHORED_REPORT_SENTINEL_sk-must-not-echo"
    _install_review_broker(
        monkeypatch,
        status_code=400,
        response={
            "status": "error",
            "error": "invalid payload: " + sentinel,
            "report_markdown": sentinel,
        },
    )

    raw_result = runtime._review_submit_handler(
        {"report_markdown": sentinel},
        task_id="session-42",
    )
    result = json.loads(raw_result)

    assert result == {
        "status": "error",
        "status_code": 400,
        "error": (
            "RSI ReviewBatch contract validation rejected the commit; submit "
            "one complete decision per bound target with matching version and head"
        ),
    }
    assert sentinel not in raw_result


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
