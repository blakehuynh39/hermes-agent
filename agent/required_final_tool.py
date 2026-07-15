"""Privacy helpers for typed required-final-tool completion views."""

from __future__ import annotations

import copy
import hashlib
import json
import re
from typing import Any


TYPED_FINAL_TOOL_ACKNOWLEDGEMENT = "Committed."

_OPAQUE_MARKDOWN_KEYS = frozenset(
    {
        "body_markdown",
        "report_markdown",
        "github_body_markdown",
        "report_body",
        "review_body",
    }
)


def _opaque_markdown_summary(
    value: Any,
    *,
    artifact_ref: str = "",
) -> dict[str, Any]:
    # Sanitization happens at more than one trust boundary (model-response
    # observers, the live transcript after a successful commit, and turn
    # finalization).  Preserve an existing opaque summary instead of hashing
    # the summary again on every pass.
    if (
        isinstance(value, dict)
        and value.get("opaque") is True
        and isinstance(value.get("byte_count"), int)
        and isinstance(value.get("sha256"), str)
        and value.get("media_type") == "text/markdown"
    ):
        summary = {
            "opaque": True,
            "byte_count": value["byte_count"],
            "sha256": value["sha256"],
            "media_type": "text/markdown",
        }
        existing_artifact_ref = str(value.get("artifact_ref") or "").strip()
        if artifact_ref or existing_artifact_ref:
            summary["artifact_ref"] = artifact_ref or existing_artifact_ref
        return summary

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


def _opaque_json_summary(value: Any, *, artifact_ref: str = "") -> dict[str, Any]:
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
        "media_type": "application/json",
    }
    if artifact_ref:
        summary["artifact_ref"] = artifact_ref
    return summary


def _sanitize_review_payload(value: Any, *, artifact_ref: str = "") -> Any:
    if isinstance(value, list):
        return [
            _sanitize_review_payload(item, artifact_ref=artifact_ref)
            for item in value
        ]
    if not isinstance(value, dict):
        return value
    sanitized: dict[str, Any] = {}
    for key, item in value.items():
        key_text = str(key)
        lowered = key_text.lower()
        if (
            lowered in _OPAQUE_MARKDOWN_KEYS
            or lowered.endswith("_body_markdown")
        ):
            sanitized[key_text] = _opaque_markdown_summary(
                item,
                artifact_ref=(
                    artifact_ref
                    if lowered in {"body_markdown", "report_markdown"}
                    else ""
                ),
            )
        else:
            sanitized[key_text] = _sanitize_review_payload(
                item,
                artifact_ref=artifact_ref,
            )
    return sanitized


def _sanitize_json_text(
    value: Any,
    *,
    artifact_ref: str = "",
    opaque_on_parse_error: bool = False,
) -> Any:
    if not isinstance(value, str):
        return _sanitize_review_payload(value, artifact_ref=artifact_ref)
    try:
        parsed = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        if opaque_on_parse_error:
            return json.dumps(
                _opaque_json_summary(value, artifact_ref=artifact_ref),
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            )
        return value
    sanitized = _sanitize_review_payload(parsed, artifact_ref=artifact_ref)
    return json.dumps(
        sanitized,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _contains_opaque_markdown_key(value: Any) -> bool:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, json.JSONDecodeError):
            # Invalid JSON must fail opaque.  Models commonly truncate a
            # quoted key, omit the quotes entirely, or emit a bridge-shaped
            # pseudo object.  Looking only for valid quoted JSON keys leaves
            # exactly those malformed responses visible to logs/hooks.
            candidate_keys: list[str] = []
            for quoted, bare in re.findall(
                r'''(?:["']([^"']+)["']|([A-Za-z_][A-Za-z0-9_-]*))\s*:''',
                value,
            ):
                candidate_keys.append(quoted or bare)
            return any(
                key.lower() in _OPAQUE_MARKDOWN_KEYS
                or key.lower().endswith("_body_markdown")
                for key in candidate_keys
            ) or any(key in value.lower() for key in _OPAQUE_MARKDOWN_KEYS)
    if isinstance(value, list):
        return any(_contains_opaque_markdown_key(item) for item in value)
    if not isinstance(value, dict):
        return False
    for key, item in value.items():
        lowered = str(key).lower()
        if lowered in _OPAQUE_MARKDOWN_KEYS or lowered.endswith("_body_markdown"):
            return True
        if isinstance(item, (dict, list)) and _contains_opaque_markdown_key(item):
            return True
    return False


def _mapping_or_attribute(value: Any, key: str, default: Any = None) -> Any:
    if isinstance(value, dict):
        return value.get(key, default)
    return getattr(value, key, default)


def _set_mapping_or_attribute(value: Any, key: str, item: Any) -> None:
    if isinstance(value, dict):
        value[key] = item
    else:
        setattr(value, key, item)


def _remove_private_assistant_fields(message: Any) -> None:
    for private_field in (
        "reasoning",
        "reasoning_content",
        "reasoning_details",
        "anthropic_content_blocks",
        "codex_reasoning_items",
        "codex_message_items",
    ):
        if isinstance(message, dict):
            message.pop(private_field, None)
        elif hasattr(message, private_field):
            try:
                setattr(message, private_field, None)
            except (AttributeError, TypeError, ValueError):
                pass


def _sanitize_tool_calls_in_place(
    tool_calls: Any,
    *,
    expected_tool_name: str = "",
    artifact_ref: str = "",
    redact_sensitive_in_all_calls: bool = False,
) -> bool:
    matched = False
    for tool_call in tool_calls or []:
        function = _mapping_or_attribute(tool_call, "function")
        if function is None:
            continue
        function_name = str(
            _mapping_or_attribute(function, "name", "") or ""
        ).strip()
        name_matches = not expected_tool_name or function_name == expected_tool_name
        if not name_matches and not redact_sensitive_in_all_calls:
            continue
        arguments = _mapping_or_attribute(function, "arguments")
        if arguments is None:
            continue
        contains_sensitive_markdown = _contains_opaque_markdown_key(arguments)
        if not name_matches and not contains_sensitive_markdown:
            continue
        sanitized_arguments = _sanitize_json_text(
            arguments,
            artifact_ref=artifact_ref,
            opaque_on_parse_error=True,
        )
        _set_mapping_or_attribute(
            function,
            "arguments",
            sanitized_arguments,
        )
        # A provider may emit a misspelled/bridge tool name that Hermes repairs
        # or unwraps after post_api_request. Sensitive typed-commit fields are
        # still enough to classify the observer payload as opaque.
        matched = matched or name_matches or contains_sensitive_markdown
    return matched


def sanitize_required_final_tool_assistant_message(
    assistant_message: Any,
    contract: dict[str, Any] | None,
    *,
    artifact_ref: str = "",
    force_opaque: bool = False,
) -> Any:
    """Return a contract-aware observer/transcript copy of one model message.

    The model response must remain intact long enough to execute the tool, but
    hooks, logs, and the durable transcript never need the authored Markdown or
    model-authored prose that accompanies a typed commit call.
    """

    expected_tool_name = str((contract or {}).get("tool_name") or "").strip()
    if not expected_tool_name:
        return assistant_message
    sanitized = copy.deepcopy(assistant_message)
    matched = _sanitize_tool_calls_in_place(
        _mapping_or_attribute(sanitized, "tool_calls", []),
        expected_tool_name=expected_tool_name,
        artifact_ref=artifact_ref,
        redact_sensitive_in_all_calls=True,
    )
    if not matched and not force_opaque:
        return sanitized
    _set_mapping_or_attribute(sanitized, "content", "")
    _remove_private_assistant_fields(sanitized)
    return sanitized


def sanitize_required_final_tool_observer_messages(
    messages: Any,
    contract: dict[str, Any] | None,
) -> list[Any]:
    """Project a message list into the typed-contract observer boundary."""

    if not isinstance(messages, list):
        return []
    if not contract:
        return list(messages)
    current_turn_start = _logical_turn_start(messages, None)
    projected = project_required_final_tool_messages(
        messages,
        contract,
        current_turn_start=current_turn_start,
    )
    expected = str(contract.get("tool_name") or "").strip()

    def _sanitize_provider_item(value: Any) -> Any:
        if isinstance(value, list):
            return [_sanitize_provider_item(item) for item in value]
        if not isinstance(value, dict):
            return value
        safe = copy.deepcopy(value)
        if safe.get("_required_final_tool_synthetic"):
            safe["content"] = "[required-final-tool repair context omitted]"
        item_name = str(safe.get("name") or "").strip()
        item_type = str(safe.get("type") or "").strip()
        if (
            item_name == expected
            and item_type in {"function_call", "tool_call", "function"}
            and "arguments" in safe
        ):
            safe["arguments"] = _sanitize_json_text(
                safe.get("arguments"),
                opaque_on_parse_error=True,
            )
        if safe.get("role") == "assistant":
            safe["content"] = ""
            _remove_private_assistant_fields(safe)
        for key, item in list(safe.items()):
            if isinstance(item, (dict, list)):
                safe[key] = _sanitize_provider_item(item)
        return safe

    return [
        (
            copy.deepcopy(message)
            if index < current_turn_start
            else _sanitize_provider_item(message)
        )
        for index, message in enumerate(projected)
    ]


def required_final_tool_contract_for_call(
    agent: Any,
    tool_name: str,
) -> dict[str, Any] | None:
    """Return the active typed contract when ``tool_name`` is its commit tool."""

    contract = getattr(agent, "required_final_tool_contract", None)
    if not isinstance(contract, dict):
        return None
    expected = str(contract.get("tool_name") or "").strip()
    if not expected or str(tool_name or "").strip() != expected:
        return None
    return contract


def required_final_tool_batch_conflict(
    tool_calls: Any,
    contract: dict[str, Any] | None,
) -> str | None:
    """Return the exclusive commit tool when it has any sibling call.

    A typed final tool is an authority boundary, not one operation in a
    parallel tool batch. Detect this against the raw call list before
    deduplication, delegation caps, or pause-tool collapsing can accidentally
    turn an invalid mixed response into an executable commit.
    """

    expected_tool_name = str((contract or {}).get("tool_name") or "").strip()
    calls = list(tool_calls or [])
    if not expected_tool_name or len(calls) <= 1:
        return None
    for tool_call in calls:
        function = _mapping_or_attribute(tool_call, "function")
        if function is None:
            continue
        function_name = str(
            _mapping_or_attribute(function, "name", "") or ""
        ).strip()
        if function_name == expected_tool_name:
            return expected_tool_name
    return None


def append_required_final_tool_batch_rejection(
    messages: list[dict[str, Any]],
    tool_calls: Any,
    contract: dict[str, Any] | None,
) -> bool:
    """Append one protocol-valid error result for every rejected batch call.

    The caller appends the assistant message containing ``tool_calls`` first.
    Pairing every call ID with a tool result preserves provider alternation and
    gives the model a repair opportunity while guaranteeing that neither the
    commit handler nor a sibling handler runs. The result deliberately
    contains no arguments or model-authored text.
    """

    calls = list(tool_calls or [])
    expected_tool_name = required_final_tool_batch_conflict(calls, contract)
    if expected_tool_name is None:
        return False

    error_content = json.dumps(
        {
            "status": "error",
            "error": {
                "code": "required_final_tool_mixed_batch",
                "message": (
                    f"{expected_tool_name} is an exclusive commit boundary and "
                    "must be the only tool call in its assistant response. No "
                    "tool call from this response was executed. Retry the commit "
                    "as one standalone tool call."
                ),
            },
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    for tool_call in calls:
        function = _mapping_or_attribute(tool_call, "function")
        function_name = str(
            _mapping_or_attribute(function, "name", "") or ""
        ).strip()
        call_id = str(
            _mapping_or_attribute(tool_call, "id", "") or ""
        ).strip()
        messages.append(
            {
                "role": "tool",
                "name": function_name,
                "tool_call_id": call_id,
                "content": error_content,
            }
        )
    return True


def sanitize_required_final_tool_arguments(
    arguments: Any,
    contract: dict[str, Any] | None,
    *,
    artifact_ref: str = "",
) -> dict[str, Any]:
    """Project typed commit arguments for observers without changing execution.

    Semantic fields remain available to policy hooks, but authored Markdown is
    represented only by byte count, SHA-256, media type, and (after commit) its
    platform artifact reference.
    """

    del contract  # The current contracts share the same opaque Markdown keys.
    if not isinstance(arguments, dict):
        return {
            "arguments": _opaque_json_summary(
                arguments,
                artifact_ref=artifact_ref,
            )
        }
    projected = _sanitize_review_payload(
        copy.deepcopy(arguments),
        artifact_ref=artifact_ref,
    )
    return projected if isinstance(projected, dict) else {}


def sanitize_required_final_tool_result(value: Any) -> str:
    """Return a result safe for generic hooks, callbacks, logs, and previews.

    A successful typed receipt is public control metadata.  Rejected/malformed
    tool output is kept available in the live model transcript for repair, but
    generic observers receive only an opaque digest so an error cannot echo an
    authored report body back into telemetry.
    """

    parsed: Any = value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, json.JSONDecodeError):
            return json.dumps(
                _opaque_json_summary(value),
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            )
    if not isinstance(parsed, dict):
        return json.dumps(
            _opaque_json_summary(parsed),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )

    status = str(parsed.get("status") or "").strip()
    receipt = parsed.get("completion_receipt")
    if status == "ok" and isinstance(receipt, dict):
        return json.dumps(
            {
                "status": "ok",
                "completion_receipt": _sanitize_review_payload(
                    copy.deepcopy(receipt)
                ),
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )

    safe: dict[str, Any] = {
        "status": status or "error",
        "result": _opaque_json_summary(value),
    }
    return json.dumps(
        safe,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _logical_turn_start(
    messages: list[Any],
    current_turn_start: int | None,
) -> int:
    if (
        isinstance(current_turn_start, int)
        and 0 <= current_turn_start < len(messages)
    ):
        return current_turn_start
    start = 0
    for index, message in enumerate(messages):
        if (
            _mapping_or_attribute(message, "role", "") == "user"
            and not _mapping_or_attribute(
                message,
                "_required_final_tool_synthetic",
                False,
            )
        ):
            start = index
    return start


def project_required_final_tool_messages(
    messages: list[dict[str, Any]],
    contract: dict[str, Any] | None,
    *,
    receipt: dict[str, Any] | None = None,
    current_turn_start: int | None = None,
    committed: bool = False,
    in_place: bool = False,
) -> list[dict[str, Any]]:
    """Project the current logical turn across a typed-commit trust boundary.

    Prior turns retain their provider replay state.  Current-turn model prose,
    reasoning, commit bodies, repair scaffolding, and rejected tool output are
    opaque.  This projection is safe before a receipt as well as after one, so
    crash-resilience persistence and failed result envelopes never need the
    live repair transcript.
    """

    if not isinstance(messages, list):
        return []
    if not contract:
        return messages if in_place else copy.deepcopy(messages)

    projected = messages if in_place else copy.deepcopy(messages)
    start = _logical_turn_start(projected, current_turn_start)
    expected_tool_name = str(contract.get("tool_name") or "").strip()
    artifact_ref = ""
    if isinstance(receipt, dict):
        artifact_ref = str(
            receipt.get("report_artifact_id")
            or receipt.get("outcome_artifact_id")
            or receipt.get("artifact_id")
            or ""
        ).strip()

    expected_call_ids: set[str] = set()
    for index, message in enumerate(projected):
        if index < start or not isinstance(message, dict):
            continue
        if message.get("role") != "assistant":
            continue
        for tool_call in message.get("tool_calls") or []:
            function = _mapping_or_attribute(tool_call, "function")
            if function is None:
                continue
            if (
                str(_mapping_or_attribute(function, "name", "") or "").strip()
                != expected_tool_name
            ):
                continue
            call_id = str(_mapping_or_attribute(tool_call, "id", "") or "").strip()
            if call_id:
                expected_call_ids.add(call_id)

    for index, message in enumerate(projected):
        if index < start or not isinstance(message, dict):
            continue
        role = message.get("role")
        if message.get("_required_final_tool_synthetic"):
            message["content"] = "[required-final-tool repair context omitted]"
            _remove_private_assistant_fields(message)
            if role == "assistant":
                _sanitize_tool_calls_in_place(
                    message.get("tool_calls") or [],
                    expected_tool_name=expected_tool_name,
                    artifact_ref=artifact_ref,
                    redact_sensitive_in_all_calls=True,
                )
            continue
        if role == "assistant":
            _remove_private_assistant_fields(message)
            _sanitize_tool_calls_in_place(
                message.get("tool_calls") or [],
                expected_tool_name=expected_tool_name,
                artifact_ref=artifact_ref,
                redact_sensitive_in_all_calls=True,
            )
            if message.get("_required_final_tool_ack"):
                message["content"] = TYPED_FINAL_TOOL_ACKNOWLEDGEMENT
            elif message.get("tool_calls"):
                message["content"] = ""
            else:
                message["content"] = (
                    TYPED_FINAL_TOOL_ACKNOWLEDGEMENT if committed else ""
                )
        elif role == "tool":
            call_id = str(message.get("tool_call_id") or "").strip()
            if call_id in expected_call_ids and "content" in message:
                message["content"] = sanitize_required_final_tool_result(
                    message.get("content")
                )
    return projected


def sanitize_required_final_tool_result_envelope(
    result: Any,
    contract: dict[str, Any] | None,
    *,
    current_turn_start: int | None = None,
) -> Any:
    """Return a subprocess/result view that never contains authored bodies."""

    if not isinstance(result, dict) or not contract:
        return result
    safe = copy.deepcopy(result)
    receipt = safe.get("required_final_tool_receipt")
    committed = isinstance(receipt, dict)
    if isinstance(safe.get("messages"), list):
        safe["messages"] = project_required_final_tool_messages(
            safe["messages"],
            contract,
            receipt=receipt if committed else None,
            current_turn_start=current_turn_start,
            committed=committed,
        )
    safe["last_reasoning"] = None
    if committed:
        safe["final_response"] = TYPED_FINAL_TOOL_ACKNOWLEDGEMENT
    else:
        # Without a verified receipt, model-authored prose is never an
        # authoritative typed-workflow result.  Keep structured error/status
        # fields, but do not let an early-return path become a prose envelope.
        safe["final_response"] = None
    return safe


def clear_typed_final_tool_transient_state(agent: Any) -> None:
    """Discard model-authored text caches after a typed commit succeeds.

    These fields support partial-stream and post-tool empty-response recovery.
    Once the receipt is authoritative, replaying commit-turn prose from either
    cache would cross the same privacy boundary as retaining it in messages.
    Streaming scrubber buffers are reset directly so held text is discarded,
    rather than flushed through user or observer callbacks.
    """

    agent._last_content_with_tools = None
    agent._last_content_tools_all_housekeeping = False
    agent._current_streamed_assistant_text = ""
    for scrubber_name in ("_stream_think_scrubber", "_stream_context_scrubber"):
        scrubber = getattr(agent, scrubber_name, None)
        reset = getattr(scrubber, "reset", None)
        if callable(reset):
            reset()


def sanitize_typed_final_tool_messages(
    messages: list[dict[str, Any]],
    receipt: dict[str, Any],
    contract: dict[str, Any] | None = None,
    *,
    in_place: bool = False,
    current_turn_start: int | None = None,
) -> list[dict[str, Any]]:
    """Return an opaque transcript after a typed commit is verified.

    The returned copy is suitable for every post-commit surface: trajectory,
    SessionDB/JSON persistence, hooks, memory, and the subprocess result.  The
    canonical Markdown remains only in the platform-owned committed artifact.
    """
    return project_required_final_tool_messages(
        messages,
        contract,
        receipt=receipt,
        current_turn_start=current_turn_start,
        committed=True,
        in_place=in_place,
    )
