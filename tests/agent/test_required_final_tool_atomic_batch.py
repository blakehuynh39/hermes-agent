"""Regression coverage for typed final-tool exclusive execution."""

from __future__ import annotations

import hashlib
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from run_agent import AIAgent


COMMIT_TOOL = "rsi_workflow_submit"
SIBLING_TOOL = "web_search"


def _tool_definitions(*names: str) -> list[dict]:
    return [
        {
            "type": "function",
            "function": {
                "name": name,
                "description": f"{name} test tool",
                "parameters": {"type": "object", "properties": {}},
            },
        }
        for name in names
    ]


def _tool_call(name: str, arguments: dict, call_id: str) -> SimpleNamespace:
    return SimpleNamespace(
        id=call_id,
        type="function",
        function=SimpleNamespace(
            name=name,
            arguments=json.dumps(arguments, ensure_ascii=False),
        ),
    )


def _response(*tool_calls: SimpleNamespace) -> SimpleNamespace:
    message = SimpleNamespace(content="private model draft", tool_calls=list(tool_calls))
    return SimpleNamespace(
        choices=[SimpleNamespace(message=message, finish_reason="tool_calls")],
        model="test/model",
        usage=None,
    )


@pytest.fixture()
def typed_agent() -> AIAgent:
    with (
        patch(
            "run_agent.get_tool_definitions",
            return_value=_tool_definitions(COMMIT_TOOL, SIBLING_TOOL),
        ),
        patch("run_agent.check_toolset_requirements", return_value={}),
        patch("run_agent.OpenAI"),
    ):
        agent = AIAgent(
            api_key="test-key-1234567890",
            base_url="https://openrouter.ai/api/v1",
            quiet_mode=True,
            skip_context_files=True,
            skip_memory=True,
            required_final_tool_contract={
                "tool_name": COMMIT_TOOL,
                "receipt_kind": "workflow_outcome_commit",
                "scope_id": "workflow-outcome:atomic-batch",
            },
        )
    agent.client = MagicMock()
    agent._cached_system_prompt = "You are helpful."
    agent._use_prompt_caching = False
    agent.tool_delay = 0
    agent.compression_enabled = False
    agent.save_trajectories = False
    agent.required_final_tool_max_attempts = 0
    return agent


def test_mixed_commit_batch_executes_nothing_then_standalone_commit_succeeds(
    typed_agent: AIAgent,
) -> None:
    rejected_body = "# Rejected draft\n\nPRIVATE_MIXED_BATCH_REPORT_42"
    committed_body = "# Exact outcome\n\nPRIVATE_REPAIRED_REPORT_42"
    mixed_commit = _tool_call(
        COMMIT_TOOL,
        {
            "obligation_version": 1,
            "outcome_kind": "complete",
            "body_markdown": rejected_body,
        },
        "mixed-commit",
    )
    sibling = _tool_call(
        SIBLING_TOOL,
        {"query": "should never execute"},
        "mixed-sibling",
    )
    repaired_commit = _tool_call(
        COMMIT_TOOL,
        {
            "obligation_version": 1,
            "outcome_kind": "complete",
            "body_markdown": committed_body,
        },
        "standalone-commit",
    )
    typed_agent.client.chat.completions.create.side_effect = [
        _response(mixed_commit, sibling),
        _response(repaired_commit),
    ]

    body_sha256 = hashlib.sha256(committed_body.encode("utf-8")).hexdigest()
    receipt = {
        "kind": "workflow_outcome_commit",
        "scope_id": "workflow-outcome:atomic-batch",
        "receipt_id": "receipt-atomic-batch",
        "outcome_artifact_id": "outcome:atomic-batch",
        "body_sha256": body_sha256,
    }
    executed: list[tuple[str, dict]] = []

    def execute(name: str, arguments: dict, *_args, **_kwargs) -> str:
        executed.append((name, json.loads(json.dumps(arguments))))
        return json.dumps({"status": "ok", "completion_receipt": receipt})

    hook_calls: list[tuple] = []

    def record_hook(*args, **kwargs):
        hook_calls.append((args, kwargs))
        return []

    with (
        patch("run_agent.handle_function_call", side_effect=execute),
        patch.object(typed_agent, "_persist_session") as persist_session,
        patch.object(typed_agent, "_save_trajectory") as save_trajectory,
        patch.object(typed_agent, "_cleanup_task_resources"),
        patch("hermes_cli.plugins.has_hook", return_value=True),
        patch("hermes_cli.plugins.invoke_hook", side_effect=record_hook),
    ):
        result = typed_agent.run_conversation("commit one durable outcome")

    # Neither call in the mixed response executed. The only handler invocation
    # is the model's repaired, standalone commit with its exact authored body.
    assert executed == [
        (
            COMMIT_TOOL,
            {
                "obligation_version": 1,
                "outcome_kind": "complete",
                "body_markdown": committed_body,
            },
        )
    ]
    assert result["completed"] is True
    assert result["final_response"] == "Committed."
    assert result["required_final_tool_receipt"] == receipt
    assert len(typed_agent.client.chat.completions.create.call_args_list) == 2

    repair_messages = typed_agent.client.chat.completions.create.call_args_list[
        1
    ].kwargs["messages"]
    paired_results = repair_messages[-2:]
    assert [message["role"] for message in paired_results] == ["tool", "tool"]
    assert [message["tool_call_id"] for message in paired_results] == [
        "mixed-commit",
        "mixed-sibling",
    ]
    for message in paired_results:
        payload = json.loads(message["content"])
        assert payload["status"] == "error"
        assert payload["error"]["code"] == "required_final_tool_mixed_batch"

    public_surfaces = {
        "result": result,
        "persisted": persist_session.call_args.args[0],
        "trajectory": save_trajectory.call_args.args[0],
        "hooks": hook_calls,
    }
    serialized_public = json.dumps(
        public_surfaces,
        ensure_ascii=False,
        default=str,
    )
    assert rejected_body not in serialized_public
    assert committed_body not in serialized_public
    assert body_sha256 in serialized_public
