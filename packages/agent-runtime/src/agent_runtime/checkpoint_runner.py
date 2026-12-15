"""Advance a native Strands agent by one supported checkpoint boundary."""

from operator import methodcaller
from typing import Any

from strands import Agent
from strands.agent.agent_result import AgentResult
from strands.experimental.checkpoint import Checkpoint

from .content_digest import content_digest


def advance(agent: Agent, data: dict[str, Any], initial_prompt: str) -> dict[str, Any]:
    """Resume the supplied checkpoint or start the first model/tool boundary."""
    checkpoint = data.get('checkpoint')
    if checkpoint:
        Checkpoint.from_dict(checkpoint)
    prompt: Any = {'checkpointResume': {'checkpoint': checkpoint}} if checkpoint else initial_prompt
    result = methodcaller('__call__', prompt)(agent)
    if not isinstance(result, AgentResult):
        raise TypeError('Unexpected Strands result type')

    messages = [dict(message) for message in agent.messages]
    checkpoint_data = result.checkpoint.to_dict() if result.checkpoint else None
    output = {
        **data,
        'messages': messages,
        'checkpoint': checkpoint_data,
        'stop_reason': result.stop_reason,
        'sequence': int(data.get('sequence', 0)) + 1,
        'messages_hash': content_digest(messages),
        'usage': result.metrics.accumulated_usage,
    }
    output['tool_calls'] = _pending_tool_calls(messages) if _after_model(checkpoint_data) else []
    output['tool_results'] = {}
    return output


def _after_model(checkpoint: dict[str, Any] | None) -> bool:
    return bool(checkpoint and checkpoint.get('position') == 'after_model')


def _pending_tool_calls(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not messages:
        return []
    calls: list[dict[str, Any]] = []
    content = messages[-1].get('content', [])
    if not isinstance(content, list):
        return calls
    for block in content:
        if not isinstance(block, dict) or 'toolUse' not in block:
            continue
        use = block['toolUse']
        calls.append(
            {
                'tool_use_id': str(use['toolUseId']),
                'name': str(use['name']),
                'arguments': dict(use.get('input', {})),
            }
        )
    return calls
