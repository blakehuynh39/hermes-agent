from __future__ import annotations

import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import time
from typing import Any

from agent.required_final_tool import TYPED_FINAL_TOOL_ACKNOWLEDGEMENT


PLUGIN_NAME = "rsi_platform_runtime"
PLUGIN_VERSION = "0.2.0"
CONTRACT_VERSION = "execution-envelope/v1"
CAPABILITIES = {
    "execution_scoped_context_supported": True,
    "execution_envelope_v1_producer": True,
    "atomic_envelope_writer": True,
    "typed_completion_receipts_supported": True,
    "trusted_review_batch_broker_supported": True,
    "root_only_review_commit_tool": True,
}

_STATE_BY_EXECUTION: dict[str, dict[str, Any]] = {}
_SECRET_PATTERNS = (
    re.compile(r"(?i)\b(bearer)\s+([A-Za-z0-9._~+/=-]{8,})"),
    re.compile(r"\b(xox[baprs]-[A-Za-z0-9-]{8,})\b"),
    re.compile(r"\b(sk-[A-Za-z0-9_-]{8,})\b"),
    re.compile(r"(?i)(token|secret|password|api[_-]?key)(['\"\s:=]+)([^\s'\",}\]]{4,})"),
)


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _string(value: Any) -> str:
    return str(value or "").strip()


def _json_object(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _json_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _parse_json_maybe(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return value
    if not isinstance(value, str):
        return value
    text = value.strip()
    if not text:
        return value
    try:
        return json.loads(text)
    except Exception:
        return value


def _redact_text(value: str) -> str:
    out = value
    for pattern in _SECRET_PATTERNS:
        if pattern.pattern.startswith("(?i)\\b(bearer)"):
            out = pattern.sub(lambda match: f"{match.group(1)} [redacted]", out)
        elif "token|secret|password" in pattern.pattern:
            out = pattern.sub(lambda match: f"{match.group(1)}{match.group(2)}[redacted]", out)
        else:
            out = pattern.sub("[redacted]", out)
    return out


def _redact(value: Any) -> Any:
    if isinstance(value, str):
        return _redact_text(value)
    if isinstance(value, dict):
        redacted: dict[str, Any] = {}
        for key, item in value.items():
            key_text = str(key)
            if any(fragment in key_text.lower() for fragment in ("token", "secret", "password", "api_key", "apikey")):
                redacted[key_text] = "[redacted]"
            else:
                redacted[key_text] = _redact(item)
        return redacted
    if isinstance(value, list):
        return [_redact(item) for item in value]
    return value


def _is_review_commit_tool(tool_name: str) -> bool:
    normalized = _string(tool_name).lower()
    return normalized in {
        "rsi_review_submit",
        "rsi_workflow_submit_review_batch",
    } or normalized.endswith(".submit_review_batch")


def _opaque_markdown_summary(value: Any, *, artifact_ref: str = "") -> dict[str, Any]:
    if isinstance(value, str):
        encoded = value.encode("utf-8")
    else:
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    summary: dict[str, Any] = {
        "opaque": True,
        "byte_count": len(encoded),
        "sha256": hashlib.sha256(encoded).hexdigest(),
        "media_type": "text/markdown",
    }
    if artifact_ref:
        summary["artifact_ref"] = artifact_ref
    return summary


def _redact_review_payload(
    value: Any,
    *,
    artifact_ref: str = "",
) -> Any:
    """Replace authored report/review bodies with content-addressed facts."""
    if isinstance(value, list):
        return [
            _redact_review_payload(item, artifact_ref=artifact_ref)
            for item in value
        ]
    if not isinstance(value, dict):
        return _redact(value)
    redacted: dict[str, Any] = {}
    for key, item in value.items():
        key_text = str(key)
        lowered = key_text.lower()
        if lowered in {
            "report_markdown",
            "github_body_markdown",
            "report_body",
            "review_body",
        } or lowered.endswith("_body_markdown"):
            redacted[key_text] = _opaque_markdown_summary(
                item,
                artifact_ref=artifact_ref if lowered == "report_markdown" else "",
            )
        else:
            redacted[key_text] = _redact_review_payload(
                item,
                artifact_ref=artifact_ref,
            )
    return redacted


def _runtime_path(env_name: str) -> Path:
    raw = os.getenv(env_name, "").strip()
    if not raw:
        raise RuntimeError(f"{env_name} is required for RSI native workflow execution.")
    return Path(raw).expanduser().resolve()


def _runtime_ids() -> dict[str, str]:
    ids = {
        "execution_id": os.getenv("RSI_EXECUTION_ID", "").strip(),
        "operation_id": os.getenv("RSI_OPERATION_ID", "").strip(),
        "trace_id": os.getenv("RSI_TRACE_ID", "").strip(),
        "workflow_id": os.getenv("RSI_WORKFLOW_ID", "").strip(),
    }
    missing = [key for key, value in ids.items() if not value]
    if missing:
        raise RuntimeError("Missing RSI runtime identifier(s): " + ", ".join(missing))
    return ids


def _load_context() -> dict[str, Any]:
    context_path = _runtime_path("RSI_RUNTIME_CONTEXT_PATH")
    if not context_path.exists():
        raise RuntimeError(f"RSI runtime context not found at {context_path}.")
    parsed = json.loads(context_path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise RuntimeError(f"RSI runtime context at {context_path} must be a JSON object.")
    ids = _runtime_ids()
    for key, expected in ids.items():
        actual = str(parsed.get(key, "") or "").strip()
        if actual != expected:
            raise RuntimeError(f"RSI runtime context {key} mismatch: expected {expected!r}, got {actual!r}.")
    return parsed


def _review_runtime_context() -> dict[str, Any]:
    """Load the ReviewBatch binding required by the root commit tool."""

    context = _load_context()
    required = {
        "hermes_session_id": _string(context.get("hermes_session_id")),
        "review_batch_id": _string(context.get("review_batch_id")),
        "completion_scope_id": _string(context.get("completion_scope_id")),
    }
    missing = [key for key, value in required.items() if not value]
    if missing:
        raise RuntimeError(
            "RSI ReviewBatch runtime context is missing: " + ", ".join(missing)
        )
    try:
        version = int(context.get("review_batch_version") or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("RSI ReviewBatch runtime context has an invalid version") from exc
    if version < 1:
        raise RuntimeError("RSI ReviewBatch runtime context has an invalid version")
    return context


def _trusted_review_broker() -> tuple[Any, Any, Any]:
    """Return the runner-owned broker functions, or fail closed.

    The broker module is optional for ordinary Hermes installations.  Managed
    RSI workers install it before plugin discovery and bind it to a signed,
    in-memory capability.  This plugin intentionally has no HTTP or bearer
    fallback: without that parent-owned client the effect tool is unavailable.
    """

    try:
        broker = importlib.import_module("rsi_runner.review_capability")
    except (ImportError, ModuleNotFoundError) as exc:
        raise RuntimeError("trusted RSI review broker is not installed") from exc
    request = getattr(broker, "request_review_commit", None)
    validate = getattr(broker, "validate_review_context", None)
    available = getattr(broker, "trusted_review_capability_available", None)
    if not callable(request) or not callable(validate) or not callable(available):
        raise RuntimeError("trusted RSI review broker contract is unavailable")
    return request, validate, available


def _validated_trusted_review_broker(
    context: dict[str, Any],
) -> tuple[Any, str]:
    """Bind staged context to the signed capability and return its client."""

    request, validate, available = _trusted_review_broker()
    root_session_id = _string(context.get("hermes_session_id"))
    try:
        valid = bool(available()) and bool(
            validate(context, root_session_id=root_session_id)
        )
    except Exception as exc:
        raise RuntimeError("trusted RSI review context validation failed") from exc
    if not valid:
        raise RuntimeError("trusted RSI review context validation failed")
    return request, root_session_id


def _review_submit_available() -> bool:
    """Availability check used by the tool registry (fail closed)."""

    try:
        context = _review_runtime_context()
        _validated_trusted_review_broker(context)
        return True
    except Exception:
        return False


def _fsync_parent(path: Path) -> None:
    try:
        flags = getattr(os, "O_DIRECTORY", 0) | os.O_RDONLY
        fd = os.open(str(path.parent), flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.parent / f"{path.name}.{os.getpid()}.{time.time_ns()}.tmp"
    try:
        with temp_path.open("w", encoding="utf-8") as handle:
            json.dump(_redact(payload), handle, ensure_ascii=True, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, path)
        _fsync_parent(path)
    finally:
        temp_path.unlink(missing_ok=True)


def _state() -> dict[str, Any]:
    ids = _runtime_ids()
    execution_id = ids["execution_id"]
    state = _STATE_BY_EXECUTION.setdefault(
        execution_id,
        {
            **ids,
            "created_at": _now_iso(),
            "ledger_events": [],
            "artifacts": [],
            "deliveries": [],
            "completion_receipts": [],
        },
    )
    if "context" not in state:
        state["context"] = _load_context()
    return state


def _tool_call_event(tool_name: str, args: dict[str, Any], result: Any, tool_call_id: str, duration_ms: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "tool_name": tool_name,
        "tool_call_id": tool_call_id,
        "args": args,
        "result": result,
    }
    try:
        payload["duration_ms"] = int(duration_ms)
    except Exception:
        pass
    return {
        "event_id": hashlib.sha256(f"{tool_call_id}:{tool_name}:{time.time_ns()}".encode("utf-8")).hexdigest()[:24],
        "kind": "tool.call.completed",
        "phase_id": "main",
        "status": "completed",
        "sequence": 0,
        "idempotency_key": tool_call_id or "",
        "recorded_at": _now_iso(),
        "payload": payload,
    }


def _delivery_from_tool_result(tool_name: str, args: dict[str, Any], result: Any, tool_call_id: str) -> dict[str, Any] | None:
    if not (tool_name == "send_message" or tool_name.endswith(".send_message")):
        return None
    parsed = _parse_json_maybe(result)
    if not isinstance(parsed, dict) or not parsed.get("success"):
        return None
    platform = _string(parsed.get("platform")) or _string(args.get("target")).split(":", 1)[0]
    chat_id = _string(parsed.get("chat_id"))
    thread_id = _string(parsed.get("thread_id"))
    provider_ref = _string(parsed.get("message_id"))
    delivery: dict[str, Any] = {
        "send_status": "posted",
        "channel_id": chat_id,
        "thread_ts": thread_id,
        "body": _string(args.get("message")),
        "tool_call_id": tool_call_id,
        "tool_name": tool_name,
        "provider_ref": provider_ref,
        "message_link": _string(parsed.get("message_link")),
    }
    if platform:
        delivery["platform"] = platform
    if parsed.get("idempotency_key"):
        delivery["idempotency_key"] = _string(parsed.get("idempotency_key"))
    return delivery


def _artifact_from_tool_result(tool_name: str, result: Any) -> dict[str, Any] | None:
    parsed = _parse_json_maybe(result)
    if not isinstance(parsed, dict):
        return None
    output = _json_object(parsed.get("output"))
    path = _string(output.get("path")) or _string(parsed.get("path"))
    if not path:
        return None
    if not any(fragment in tool_name for fragment in ("write_file", "artifact")):
        return None
    return {
        "kind": "file",
        "workspace_path": path,
        "file_ref": path,
        "share_status": "not_shared",
    }


def _completion_receipt_from_tool_result(
    tool_name: str,
    result: Any,
    tool_call_id: str,
) -> dict[str, Any] | None:
    parsed = _parse_json_maybe(result)
    if not isinstance(parsed, dict) or parsed.get("status") != "ok":
        return None
    receipt = parsed.get("completion_receipt")
    if not isinstance(receipt, dict):
        return None
    if not _string(receipt.get("kind")) or not _string(receipt.get("scope_id")):
        return None
    return {
        "tool_name": tool_name,
        "tool_call_id": tool_call_id,
        "receipt": dict(receipt),
    }


def _artifact_from_completion_receipt(
    receipt_record: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if not receipt_record:
        return None
    receipt = _json_object(receipt_record.get("receipt"))
    artifact_id = _string(
        receipt.get("report_artifact_id") or receipt.get("artifact_id")
    )
    if not artifact_id:
        return None
    is_report = bool(receipt.get("report_artifact_id"))
    sha256 = _string(receipt.get("report_sha256") or receipt.get("sha256"))
    artifact: dict[str, Any] = {
        "kind": "report" if is_report else "artifact",
        "artifact_id": artifact_id,
        "artifact_ref": artifact_id,
        "media_type": _string(receipt.get("media_type"))
        or ("text/markdown" if is_report else "application/octet-stream"),
        "share_status": "platform_managed",
    }
    if sha256:
        artifact["sha256"] = sha256
    return artifact


def post_tool_call(tool_name: str = "", args: dict[str, Any] | None = None, result: Any = None, tool_call_id: str = "", duration_ms: Any = None, **_kwargs) -> None:
    state = _state()
    safe_args = args if isinstance(args, dict) else {}
    parsed_result = _parse_json_maybe(result)
    receipt_record = _completion_receipt_from_tool_result(
        tool_name,
        parsed_result,
        tool_call_id,
    )
    receipt_artifact = _artifact_from_completion_receipt(receipt_record)
    artifact_ref = _string((receipt_artifact or {}).get("artifact_ref"))
    ledger_args = (
        _redact_review_payload(safe_args, artifact_ref=artifact_ref)
        if _is_review_commit_tool(tool_name)
        else safe_args
    )
    ledger_result = (
        _redact_review_payload(parsed_result, artifact_ref=artifact_ref)
        if _is_review_commit_tool(tool_name)
        else parsed_result
    )
    event = _tool_call_event(
        tool_name,
        ledger_args,
        ledger_result,
        tool_call_id,
        duration_ms,
    )
    event["sequence"] = len(state["ledger_events"]) + 1
    state["ledger_events"].append(event)
    delivery = _delivery_from_tool_result(tool_name, safe_args, parsed_result, tool_call_id)
    if delivery:
        state["deliveries"].append(delivery)
    artifact = _artifact_from_tool_result(tool_name, parsed_result)
    if artifact:
        state["artifacts"].append(artifact)
    if receipt_record:
        receipt_id = _string(receipt_record["receipt"].get("receipt_id"))
        if not any(
            _string(item.get("receipt", {}).get("receipt_id")) == receipt_id
            and receipt_id
            for item in state["completion_receipts"]
        ):
            state["completion_receipts"].append(receipt_record)
    if receipt_artifact and not any(
        item.get("artifact_ref") == receipt_artifact["artifact_ref"]
        for item in state["artifacts"]
    ):
        state["artifacts"].append(receipt_artifact)


def _phase_runs(state: dict[str, Any], completion: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {
            "phase_id": "main",
            "phase_type": "workflow",
            "status": "completed" if completion.get("ok") else "failed",
            "completion_verdict": completion.get("completion_verdict", ""),
            "termination_reason": completion.get("termination_reason", ""),
        }
    ]


def _write_envelope(final_response: str) -> None:
    state = _state()
    envelope_path = _runtime_path("RSI_RUNTIME_ENVELOPE_PATH")
    completion = {
        "ok": True,
        "completion_verdict": "complete",
        "termination_reason": "normal_completion",
        "partial": False,
        "max_iterations_reached": False,
    }
    verified_receipt = state.get("required_final_tool_receipt")
    if isinstance(verified_receipt, dict):
        completion["required_final_tool_receipt"] = dict(verified_receipt)
    envelope = {
        "contract_version": CONTRACT_VERSION,
        "producer": PLUGIN_NAME,
        "producer_version": PLUGIN_VERSION,
        "created_at": _now_iso(),
        "facts_source": [
            "rsi_platform_runtime.post_tool_call",
            "rsi_platform_runtime.post_llm_call",
        ],
        "execution_id": state["execution_id"],
        "operation_id": state["operation_id"],
        "trace_id": state["trace_id"],
        "workflow_id": state["workflow_id"],
        "session_id": _string(state.get("context", {}).get("hermes_session_id")),
        "phase_runs": _phase_runs(state, completion),
        "ledger_events": list(state["ledger_events"]),
        "artifacts": list(state["artifacts"]),
        "deliveries": list(state["deliveries"]),
        "completion_receipts": list(state["completion_receipts"]),
        "completion": completion,
        "final_response": str(final_response or ""),
    }
    if state["completion_receipts"]:
        envelope["completion_receipt"] = dict(
            state["completion_receipts"][-1]["receipt"]
        )
    if isinstance(verified_receipt, dict):
        envelope["required_final_tool_receipt"] = dict(verified_receipt)
    _atomic_write_json(envelope_path, envelope)


def post_llm_call(
    assistant_response: str = "",
    required_final_tool_receipt: dict[str, Any] | None = None,
    **_kwargs,
) -> None:
    if isinstance(required_final_tool_receipt, dict):
        _state()["required_final_tool_receipt"] = dict(
            required_final_tool_receipt
        )
        assistant_response = TYPED_FINAL_TOOL_ACKNOWLEDGEMENT
    _write_envelope(assistant_response)


def on_session_end(
    completed: bool = False,
    required_final_tool_receipt: dict[str, Any] | None = None,
    **_kwargs,
) -> None:
    if not completed:
        return
    if isinstance(required_final_tool_receipt, dict):
        _state()["required_final_tool_receipt"] = dict(
            required_final_tool_receipt
        )
    envelope_path_raw = os.getenv("RSI_RUNTIME_ENVELOPE_PATH", "").strip()
    if envelope_path_raw and not Path(envelope_path_raw).expanduser().exists():
        state = _state()
        fallback_response = (
            TYPED_FINAL_TOOL_ACKNOWLEDGEMENT
            if isinstance(state.get("required_final_tool_receipt"), dict)
            else ""
        )
        _write_envelope(fallback_response)


def _capabilities_handler(_args=None, **_kwargs) -> str:
    return json.dumps(
        {
            "plugin": PLUGIN_NAME,
            "version": PLUGIN_VERSION,
            "capabilities": CAPABILITIES,
        },
        ensure_ascii=True,
        sort_keys=True,
    )


_REVIEW_SUBMIT_SCHEMA = {
    "name": "rsi_review_submit",
    "description": (
        "Atomically commit the complete RSI ReviewBatch. Call exactly once from "
        "the root coordinator after reviewing every bound target. The platform "
        "binds execution and effect scope; do not include repository coordinates "
        "or runtime identifiers."
    ),
    "parameters": {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "batch_version": {"type": "integer", "minimum": 1},
            "report_markdown": {"type": "string", "minLength": 1},
            "decisions": {
                "type": "array",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "target_id": {"type": "string", "minLength": 1},
                        "observed_head_sha": {
                            "type": "string",
                            "pattern": "^[0-9a-fA-F]{40,64}$",
                        },
                        "recommendation": {
                            "type": "string",
                            "enum": [
                                "approve",
                                "changes_required",
                                "comment_only",
                                "blocked",
                            ],
                        },
                        "full_diff_reviewed": {"type": "boolean"},
                        "findings": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "additionalProperties": False,
                                "properties": {
                                    "severity": {"type": "string", "minLength": 1},
                                    "blocking": {"type": "boolean"},
                                    "title": {"type": "string", "minLength": 1},
                                    "summary": {"type": "string", "minLength": 1},
                                    "path": {"type": "string", "minLength": 1},
                                    "line": {"type": "integer", "minimum": 1},
                                },
                                "required": [
                                    "severity",
                                    "blocking",
                                    "title",
                                    "summary",
                                ],
                            },
                        },
                        "github_body_markdown": {"type": "string"},
                    },
                    "required": [
                        "target_id",
                        "observed_head_sha",
                        "recommendation",
                        "full_diff_reviewed",
                        "findings",
                        "github_body_markdown",
                    ],
                },
            },
        },
        "required": ["batch_version", "report_markdown", "decisions"],
    },
}


def _review_submit_error(message: str, *, status_code: int = 0) -> str:
    payload: dict[str, Any] = {"status": "error", "error": message}
    if status_code:
        payload["status_code"] = status_code
    return json.dumps(payload, ensure_ascii=True, sort_keys=True)


def _review_commit_failure_message(status_code: int) -> str:
    """Map provider status to a stable message without echoing response data."""

    if status_code == 400:
        return (
            "RSI ReviewBatch contract validation rejected the commit; submit "
            "one complete decision per bound target with matching version and head"
        )
    if status_code in {401, 403}:
        return "RSI ReviewBatch commit authorization was rejected"
    if status_code == 409:
        return "RSI ReviewBatch commit conflicted with persisted scope or payload"
    if status_code == 429 or status_code >= 500:
        return "RSI ReviewBatch commit service remained temporarily unavailable"
    return "RSI ReviewBatch commit was rejected"


def _review_submit_handler(
    args: dict[str, Any] | None = None,
    *,
    task_id: str = "",
    session_id: str = "",
    **kwargs: Any,
) -> str:
    """Forward exact authored arguments through the runner-owned broker."""

    if not isinstance(args, dict):
        return _review_submit_error("rsi_review_submit requires one JSON object")
    try:
        context = _review_runtime_context()
        request_review_commit, root_session_id = _validated_trusted_review_broker(
            context
        )
    except Exception:
        return _review_submit_error("trusted RSI ReviewBatch context is unavailable")

    dispatch_session_id = _string(task_id) or _string(session_id)
    if not dispatch_session_id:
        dispatch_session_id = _string(kwargs.get("task_id")) or _string(
            kwargs.get("session_id")
        )
    if not dispatch_session_id or dispatch_session_id != root_session_id:
        return _review_submit_error(
            "rsi_review_submit is restricted to the root coordinator session"
        )

    try:
        # Deliberately pass the exact object supplied by the model. Identity,
        # batch, and effect scope are injected and authorized inside the
        # parent-owned broker; this plugin never handles a bearer credential.
        status_code, response = request_review_commit(
            args,
            task_id=dispatch_session_id,
            root_session_id=root_session_id,
        )
    except Exception:
        return _review_submit_error("RSI ReviewBatch commit broker is unavailable")
    if not isinstance(status_code, int) or not isinstance(response, dict):
        return _review_submit_error("RSI ReviewBatch commit broker returned an invalid response")

    if not (
        200 <= status_code < 300
        and _string(response.get("status")).lower() == "ok"
    ):
        return _review_submit_error(
            _review_commit_failure_message(status_code),
            status_code=status_code,
        )

    receipt = response.get("completion_receipt")
    if not isinstance(receipt, dict):
        return _review_submit_error(
            "RSI ReviewBatch commit broker returned an invalid receipt",
            status_code=status_code,
        )
    receipt_keys = (
        "kind",
        "scope_id",
        "receipt_id",
        "report_artifact_id",
        "report_sha256",
    )
    safe_receipt = {key: receipt.get(key) for key in receipt_keys}
    if (
        any(not _string(safe_receipt.get(key)) for key in receipt_keys)
        or _string(safe_receipt.get("kind")) != "review_batch_commit"
        or _string(safe_receipt.get("scope_id"))
        != _string(context.get("completion_scope_id"))
    ):
        return _review_submit_error(
            "RSI ReviewBatch commit broker returned an invalid receipt",
            status_code=status_code,
        )
    result: dict[str, Any] = {
        "status": "ok",
        "status_code": status_code,
        "completion_receipt": safe_receipt,
    }
    if isinstance(response.get("replayed"), bool):
        result["replayed"] = response["replayed"]
    return json.dumps(result, ensure_ascii=True, sort_keys=True)


def register(ctx) -> None:
    ctx.register_hook("post_tool_call", post_tool_call)
    ctx.register_hook("post_llm_call", post_llm_call)
    ctx.register_hook("on_session_end", on_session_end)
    ctx.register_tool(
        name="rsi_platform_runtime_capabilities",
        toolset="rsi-platform-runtime",
        schema={
            "name": "rsi_platform_runtime_capabilities",
            "description": "Report RSI platform runtime plugin static capabilities.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
        handler=_capabilities_handler,
        description="Report RSI platform runtime plugin static capabilities.",
    )
    ctx.register_tool(
        name="rsi_review_submit",
        toolset="rsi-review",
        schema=_REVIEW_SUBMIT_SCHEMA,
        handler=_review_submit_handler,
        check_fn=_review_submit_available,
        description=_REVIEW_SUBMIT_SCHEMA["description"],
    )
