import hashlib
import json

from agent.required_final_tool import (
    project_required_final_tool_messages,
    sanitize_required_final_tool_assistant_message,
    sanitize_required_final_tool_observer_messages,
    sanitize_required_final_tool_result,
    sanitize_required_final_tool_result_envelope,
    sanitize_typed_final_tool_messages,
)


CONTRACT = {
    "tool_name": "rsi_workflow_submit",
    "receipt_kind": "workflow_outcome_commit",
    "scope_id": "workflow-outcome:test",
}


def _assistant_message(tool_name: str, arguments: str) -> dict:
    return {
        "role": "assistant",
        "content": "PRIVATE_MODEL_PROSE",
        "reasoning": "PRIVATE_REASONING",
        "tool_calls": [
            {
                "id": "call-1",
                "type": "function",
                "function": {"name": tool_name, "arguments": arguments},
            }
        ],
    }


def test_observer_copy_redacts_exact_contract_without_mutating_execution_message():
    body = "# PRIVATE_WORKFLOW_BODY"
    raw = _assistant_message(
        "rsi_workflow_submit",
        json.dumps({"body_markdown": body, "outcome_kind": "complete"}),
    )

    observed = sanitize_required_final_tool_assistant_message(raw, CONTRACT)

    assert body in raw["tool_calls"][0]["function"]["arguments"]
    assert raw["content"] == "PRIVATE_MODEL_PROSE"
    assert observed["content"] == ""
    assert "reasoning" not in observed
    observed_args = json.loads(
        observed["tool_calls"][0]["function"]["arguments"]
    )
    assert observed_args["body_markdown"] == {
        "byte_count": len(body.encode("utf-8")),
        "media_type": "text/markdown",
        "opaque": True,
        "sha256": hashlib.sha256(body.encode("utf-8")).hexdigest(),
    }


def test_observer_copy_fails_closed_for_malformed_typed_arguments():
    malformed = '{"body_markdown":"PRIVATE_MALFORMED_BODY"'
    raw = _assistant_message("rsi_workflow_submit", malformed)

    observed = sanitize_required_final_tool_assistant_message(raw, CONTRACT)

    serialized = json.dumps(observed, ensure_ascii=False)
    assert "PRIVATE_MALFORMED_BODY" not in serialized
    opaque_args = json.loads(observed["tool_calls"][0]["function"]["arguments"])
    assert opaque_args["media_type"] == "application/json"
    assert opaque_args["sha256"] == hashlib.sha256(
        malformed.encode("utf-8")
    ).hexdigest()


def test_redaction_is_contract_aware_and_idempotent():
    unrelated = _assistant_message(
        "read_file",
        json.dumps({"path": "body_markdown-not-a-field.txt"}),
    )
    observed_unrelated = sanitize_required_final_tool_assistant_message(
        unrelated,
        CONTRACT,
    )
    assert observed_unrelated == unrelated

    body = "PRIVATE_IDEMPOTENT_BODY"
    messages = [
        {"role": "user", "content": "commit"},
        _assistant_message(
            "rsi_workflow_submit",
            json.dumps({"body_markdown": body}),
        ),
    ]
    receipt = {"outcome_artifact_id": "outcome:test"}

    once = sanitize_typed_final_tool_messages(messages, receipt, CONTRACT)
    twice = sanitize_typed_final_tool_messages(once, receipt, CONTRACT)

    assert twice == once
    assert body not in json.dumps(twice, ensure_ascii=False)


def test_force_opaque_suppresses_plain_prose_when_commit_call_is_missing():
    message = {
        "role": "assistant",
        "content": "PRIVATE_MISSING_COMMIT_PROSE",
        "reasoning": "PRIVATE_MISSING_COMMIT_REASONING",
        "tool_calls": [],
    }

    observed = sanitize_required_final_tool_assistant_message(
        message,
        CONTRACT,
        force_opaque=True,
    )

    assert observed["content"] == ""
    assert "reasoning" not in observed
    assert message["content"] == "PRIVATE_MISSING_COMMIT_PROSE"


def test_current_turn_projection_preserves_historical_provider_replay_fields():
    prior_assistant = {
        "role": "assistant",
        "content": "HISTORICAL_ASSISTANT_CONTENT",
        "reasoning": "HISTORICAL_REASONING",
        "reasoning_details": [{"text": "HISTORICAL_REASONING_DETAILS"}],
        "anthropic_content_blocks": [
            {"type": "thinking", "thinking": "HISTORICAL_ANTHROPIC"}
        ],
        "codex_reasoning_items": [
            {"type": "reasoning", "text": "HISTORICAL_CODEX_REASONING"}
        ],
        "codex_message_items": [
            {"type": "message", "content": "HISTORICAL_CODEX_MESSAGE"}
        ],
    }
    body = "PRIVATE_CURRENT_TURN_BODY"
    messages = [
        {"role": "user", "content": "prior turn"},
        prior_assistant,
        {"role": "user", "content": "current turn"},
        _assistant_message(
            "rsi_workflow_submit",
            json.dumps({"body_markdown": body}),
        ),
    ]

    persisted = project_required_final_tool_messages(
        messages,
        CONTRACT,
        current_turn_start=2,
    )
    observed = sanitize_required_final_tool_observer_messages(
        messages,
        CONTRACT,
    )

    assert persisted[1] == prior_assistant
    assert observed[1] == prior_assistant
    for projection in (persisted, observed):
        serialized_current_turn = json.dumps(projection[2:], ensure_ascii=False)
        assert body not in serialized_current_turn
        assert "PRIVATE_MODEL_PROSE" not in serialized_current_turn
        assert "PRIVATE_REASONING" not in serialized_current_turn


def test_rejected_result_and_missing_result_envelope_are_opaque():
    body = "PRIVATE_REJECTED_RESULT_BODY"
    rejected = json.dumps(
        {
            "status": "error",
            "error": f"provider echoed {body}",
        }
    )
    safe_result = sanitize_required_final_tool_result(rejected)

    assert body not in safe_result
    parsed_safe_result = json.loads(safe_result)
    assert parsed_safe_result["status"] == "error"
    assert parsed_safe_result["result"]["opaque"] is True

    raw_envelope = {
        "final_response": f"model fallback {body}",
        "messages": [
            {"role": "user", "content": "commit"},
            _assistant_message(
                "rsi_workflow_submit",
                json.dumps({"body_markdown": body}),
            ),
            {
                "role": "tool",
                "tool_call_id": "call-1",
                "content": rejected,
            },
        ],
        "last_reasoning": f"reasoning {body}",
        "failed": True,
    }
    safe_envelope = sanitize_required_final_tool_result_envelope(
        raw_envelope,
        CONTRACT,
        current_turn_start=0,
    )

    assert body not in json.dumps(safe_envelope, ensure_ascii=False)
    assert safe_envelope["final_response"] is None
    assert safe_envelope["last_reasoning"] is None
    assert safe_envelope["failed"] is True
