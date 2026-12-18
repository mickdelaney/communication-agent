"""Advance a native Strands agent by one supported checkpoint boundary."""

from typing import Any, TypedDict, cast

from strands import Agent
from strands.agent.agent_result import AgentResult
from strands.experimental.checkpoint import Checkpoint, CheckpointPosition
from strands.types.agent import AgentInput

from .json_fingerprint import json_sha256


class CheckpointData(TypedDict):
    """Serialized Strands checkpoint marker, suitable for JSON persistence."""

    position: CheckpointPosition
    cycle_index: int
    schema_version: str


class CheckpointResume(TypedDict):
    checkpoint: CheckpointData


class CheckpointResumePrompt(TypedDict):
    checkpointResume: CheckpointResume


def advance(agent: Agent, data: dict[str, Any], initial_prompt: str) -> dict[str, Any]:
    """Run one Strands invocation from a fresh prompt or saved checkpoint.

    On a fresh run, this passes ``initial_prompt`` to the agent. If ``data``
    contains a serialized Strands checkpoint, it validates the checkpoint and
    resumes the agent using Strands' ``checkpointResume`` prompt shape. The
    agent must have been created with ``checkpointing=True``. Strands then runs
    until its next checkpoint boundary or until the turn completes.

    The returned mapping preserves caller-owned fields from ``data`` and
    updates the checkpoint, agent messages, sequence, usage, and message hash.
    When Strands paused at ``after_model``, it also exposes the model's pending
    tool calls for inspection. This helper does not persist the returned state;
    the caller must durably save it and restore the matching Strands session
    history before resuming. The checkpoint marker itself contains no history.

    The checkpoint key and surrounding ``data`` mapping are this package's
    application convention. The checkpoint payload and ``checkpointResume``
    protocol are Strands' experimental API, so they may change with Strands
    versions.

    Args:
        agent: A Strands agent configured with ``checkpointing=True``.
        data: Caller-owned run state. A serialized Strands checkpoint may be
            stored under the ``checkpoint`` key.
        initial_prompt: Prompt passed to the agent when no checkpoint is stored.

    Returns:
        A new run-state mapping containing the updated Strands checkpoint and
        messages, an incremented sequence, usage metrics, and pending tool calls
        when paused after the model response.

    Raises:
        TypeError: If ``data['checkpoint']`` is not a dictionary or Strands
            returns an unexpected result type.
        CheckpointException: If Strands rejects the checkpoint schema version.
    """
    serialized_checkpoint = data.get('checkpoint')
    checkpoint: CheckpointData | None = None
    if serialized_checkpoint is not None:
        if not isinstance(serialized_checkpoint, dict):
            raise TypeError('checkpoint must be a serialized Strands checkpoint object')
        parsed = Checkpoint.from_dict(serialized_checkpoint)
        checkpoint = cast(CheckpointData, parsed.to_dict())

    prompt: AgentInput = initial_prompt
    if checkpoint is not None:
        # The runtime supports this experimental shape, but AgentInput does not
        # currently include checkpointResume in its declared union.
        resume_prompt: CheckpointResumePrompt = {'checkpointResume': {'checkpoint': checkpoint}}
        prompt = cast(AgentInput, resume_prompt)
    result = agent(prompt)
    if not isinstance(result, AgentResult):
        raise TypeError('Unexpected Strands result type')

    messages = [dict(message) for message in agent.messages]
    checkpoint_data = (
        cast(CheckpointData, result.checkpoint.to_dict()) if result.checkpoint else None
    )
    output = {
        **data,
        'messages': messages,
        'checkpoint': checkpoint_data,
        'stop_reason': result.stop_reason,
        'sequence': int(data.get('sequence', 0)) + 1,
        'messages_sha256': json_sha256(messages),
        'usage': result.metrics.accumulated_usage,
    }
    output['tool_calls'] = _pending_tool_calls(messages) if _after_model(checkpoint_data) else []
    output['tool_results'] = {}
    return output


def _after_model(checkpoint: CheckpointData | None) -> bool:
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
