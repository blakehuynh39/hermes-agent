"""Privacy helpers for typed required-final-tool completion views."""

from __future__ import annotations

import copy
import hashlib
import json
from typing import Any


TYPED_FINAL_TOOL_ACKNOWLEDGEMENT = "Committed."

_OPAQUE_MARKDOWN_KEYS = frozenset(
    {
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
                    artifact_ref if lowered == "report_markdown" else ""
                ),
            )
        else:
            sanitized[key_text] = _sanitize_review_payload(
                item,
                artifact_ref=artifact_ref,
            )
    return sanitized


def _sanitize_json_text(value: Any, *, artifact_ref: str = "") -> Any:
    if not isinstance(value, str):
        return _sanitize_review_payload(value, artifact_ref=artifact_ref)
    try:
        parsed = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return value
    sanitized = _sanitize_review_payload(parsed, artifact_ref=artifact_ref)
    return json.dumps(
        sanitized,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def sanitize_typed_final_tool_messages(
    messages: list[dict[str, Any]],
    receipt: dict[str, Any],
) -> list[dict[str, Any]]:
    """Return an RSI-safe result view without mutating durable messages.

    The session/trajectory keeps the model's real conversation.  The returned
    subprocess view removes current-turn prose and reasoning, and replaces
    authored report/review tool arguments with content-addressed metadata.
    """
    sanitized = copy.deepcopy(messages)
    artifact_ref = str(
        receipt.get("report_artifact_id") or receipt.get("artifact_id") or ""
    ).strip()

    current_turn_start = 0
    for index, message in enumerate(sanitized):
        if isinstance(message, dict) and message.get("role") == "user":
            current_turn_start = index

    for index, message in enumerate(sanitized):
        if not isinstance(message, dict):
            continue
        role = message.get("role")
        if role == "assistant":
            for private_field in (
                "reasoning",
                "reasoning_content",
                "reasoning_details",
                "anthropic_content_blocks",
                "codex_reasoning_items",
                "codex_message_items",
            ):
                message.pop(private_field, None)
            for tool_call in message.get("tool_calls") or []:
                if not isinstance(tool_call, dict):
                    continue
                function = tool_call.get("function")
                if not isinstance(function, dict) or "arguments" not in function:
                    continue
                function["arguments"] = _sanitize_json_text(
                    function.get("arguments"),
                    artifact_ref=artifact_ref,
                )
            if index >= current_turn_start:
                message["content"] = (
                    "" if message.get("tool_calls") else TYPED_FINAL_TOOL_ACKNOWLEDGEMENT
                )
        elif role == "tool" and "content" in message:
            message["content"] = _sanitize_json_text(
                message.get("content"),
                artifact_ref=artifact_ref,
            )
    return sanitized
