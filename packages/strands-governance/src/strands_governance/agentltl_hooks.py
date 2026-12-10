"""AgentLTL enforcement at Strands' supported tool-dispatch hooks."""

from collections.abc import Sequence
from typing import Any

from agentltl import Enforcer
from strands.hooks.events import (
    AfterModelCallEvent,
    AfterToolCallEvent,
    BeforeInvocationEvent,
    BeforeToolCallEvent,
)
from strands.hooks.registry import HookProvider, HookRegistry


class AgentLTLHooks(HookProvider):
    """Apply a separate AgentLTL trace to each Strands invocation."""

    def __init__(self, constraints: Sequence[Any] = ()) -> None:
        self._constraints = list(constraints)
        self._enforcer = Enforcer(self._constraints)
        self._generation = 0
        self._step = 0
        self._tool_calls: list[dict[str, str]] = []

    def register_hooks(self, registry: HookRegistry, **_: Any) -> None:
        registry.add_callback(BeforeInvocationEvent, self._before_invocation)
        registry.add_callback(AfterModelCallEvent, self._after_model_call)
        registry.add_callback(BeforeToolCallEvent, self._before_tool_call)
        registry.add_callback(AfterToolCallEvent, self._after_tool_call)

    def _before_invocation(self, event: BeforeInvocationEvent) -> None:
        del event
        self._enforcer = Enforcer(self._constraints)
        self._generation = 0
        self._step = 0
        self._tool_calls = []

    def _after_model_call(self, event: AfterModelCallEvent) -> None:
        del event
        self._generation += 1
        self._enforcer.begin_generation(key=self._generation)

    def _before_tool_call(self, event: BeforeToolCallEvent) -> None:
        tool_use = event.tool_use
        name = str(tool_use.get('name', ''))
        arguments = tool_use.get('input', {})
        decision = self._enforcer.check(
            name,
            arguments if isinstance(arguments, dict) else {},
            step_number=self._step,
            generation=self._generation,
        )
        if decision.allowed:
            return

        # Strands reports the denial to the model without executing the tool.
        event.cancel_tool = decision.feedback or 'This tool call was blocked by policy.'
        self._tool_calls.append(
            {'name': name, 'toolUseId': str(tool_use.get('toolUseId', '')), 'status': 'blocked'}
        )

    def _after_tool_call(self, event: AfterToolCallEvent) -> None:
        if event.cancel_message is not None:
            self._step += 1
            return
        tool_use = event.tool_use
        result = event.result
        status = result.get('status') if isinstance(result, dict) else None
        self._enforcer.record_completed(
            str(tool_use.get('name', '')),
            tool_use.get('input', {}) if isinstance(tool_use.get('input'), dict) else {},
            tool_id=str(tool_use.get('toolUseId', '')),
            result={'status': status} if status is not None else None,
        )
        self._tool_calls.append(
            {
                'name': str(tool_use.get('name', '')),
                'toolUseId': str(tool_use.get('toolUseId', '')),
                'status': str(status or 'completed'),
            }
        )
        self._step += 1

    @property
    def tool_calls(self) -> list[dict[str, str]]:
        return list(self._tool_calls)
