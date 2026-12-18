"""Framework-neutral contract between an agent process and its handler."""

import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class AgentProcessContext:
    """Input supplied to one handler invocation for a persisted process.

    Each field carries standard dataclass metadata so adapters and tools can
    describe this contract without depending on a particular agent framework.
    """

    process_id: uuid.UUID = field(
        metadata={
            'description': 'Stable identifier for this durable process stream.',
            'semantic_type': 'process-identifier',
            'owner': 'process-manager',
        }
    )
    agent_name: str = field(
        metadata={
            'description': 'Registered handler name selected to execute this process.',
            'semantic_type': 'handler-name',
            'owner': 'application',
        }
    )
    session_id: str = field(
        metadata={
            'description': 'Conversation or session identifier used by the agent handler.',
            'semantic_type': 'conversation-identifier',
            'owner': 'application',
        }
    )
    state: dict[str, Any] = field(
        metadata={
            'description': 'Latest committed state snapshot supplied as input to this step.',
            'semantic_type': 'agent-state',
            'schema_scope': 'per-agent',
            'owner': 'agent-handler',
        }
    )
    metadata: dict[str, Any] = field(
        metadata={
            'description': 'Caller-supplied process context that remains stable across steps.',
            'semantic_type': 'process-metadata',
            'schema_scope': 'per-agent-or-caller',
            'owner': 'caller',
        }
    )
    attempt: int = field(
        metadata={
            'description': 'Attempt number for the current handler step, including retries.',
            'semantic_type': 'retry-counter',
            'owner': 'process-manager',
        }
    )


@dataclass(frozen=True)
class AgentTransition:
    """Result of one handler invocation, committed as one process step.

    Field metadata describes the stable contract. The event payload and state
    keys remain specific to the registered agent and should have their own
    schemas when exposed to tools.
    """

    event_type: str = field(
        metadata={
            'description': 'Name of the domain or execution event appended for this step.',
            'semantic_type': 'event-type',
            'owner': 'agent-handler',
        }
    )
    protojson: dict[str, Any] = field(
        metadata={
            'description': 'JSON event payload recorded with the process snapshot.',
            'semantic_type': 'event-payload',
            'schema_scope': 'per-agent-event-type',
            'owner': 'agent-handler',
        }
    )
    state: dict[str, Any] = field(
        metadata={
            'description': 'Next state snapshot to persist after this handler step.',
            'semantic_type': 'agent-state',
            'schema_scope': 'per-agent',
            'owner': 'agent-handler',
        }
    )
    complete: bool = field(
        default=False,
        metadata={
            'description': 'Whether this step finishes the process; false schedules another step.',
            'semantic_type': 'terminal-state-flag',
            'owner': 'agent-handler',
        },
    )


AgentHandler = Callable[[AgentProcessContext], AgentTransition]
"""Callable that performs one process step and returns its durable result."""
