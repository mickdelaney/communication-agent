"""PostgreSQL stream and event tables for agent processes."""

from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import JSON, Boolean, DateTime, ForeignKey, Index, Integer, String, Text, Uuid, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def _json_document() -> JSON:
    """Use PostgreSQL JSONB in production and standard JSON for isolated unit tests."""
    return JSON().with_variant(JSONB, 'postgresql')


class ProcessStatus(StrEnum):
    """Lifecycle status of a durable agent process."""

    PENDING = 'pending'
    RUNNING = 'running'
    COMPLETED = 'completed'
    FAILED = 'failed'


class Base(DeclarativeBase):
    """ORM metadata owned by the Strands PostgreSQL adapter."""


class AgentProcess(Base):
    """Materialized stream head; the append-only events remain the process history."""

    __tablename__ = 'agent_processes'
    __table_args__ = (
        Index('ix_agent_processes_ready', 'status', 'available_at', 'created_at'),
        Index('ix_agent_processes_agent_status', 'agent_name', 'status'),
        {
            'comment': (
                'Current materialized state of each durable agent process. '
                'The ordered agent_process_events rows hold its execution history.'
            ),
            'info': {
                'agentic': {
                    'purpose': 'Durable process stream head and worker coordination state.',
                    'authoritative_history': 'agent_process_events',
                    'owner': 'strands-postgres',
                }
            },
        },
    )

    id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
        comment='Stable identifier for this process stream.',
        info={
            'agentic': {
                'semantic_type': 'process-identifier',
                'owner': 'strands-postgres',
                'sensitivity': 'internal',
            }
        },
    )
    agent_name: Mapped[str] = mapped_column(
        String(120),
        nullable=False,
        comment='Application-registered handler name that owns this process.',
        info={'agentic': {'semantic_type': 'handler-name', 'owner': 'application'}},
    )
    session_id: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        comment='Conversation or session identifier used by the agent handler.',
        info={
            'agentic': {
                'semantic_type': 'conversation-identifier',
                'owner': 'application',
                'sensitivity': 'potentially-personal',
            }
        },
    )
    status: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        comment='Process lifecycle: pending, running, completed, or failed.',
        info={
            'agentic': {
                'semantic_type': 'process-status',
                'allowed_values': [status.value for status in ProcessStatus],
                'owner': 'strands-postgres',
            }
        },
    )
    version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        comment='Sequence number of the latest event in this process stream.',
        info={'agentic': {'semantic_type': 'event-sequence', 'owner': 'strands-postgres'}},
    )
    current_state: Mapped[dict] = mapped_column(
        _json_document(),
        nullable=False,
        default=dict,
        comment=(
            'Latest committed agent state snapshot. Its keys and value meanings are '
            'defined by the registered agent, not by this table.'
        ),
        info={
            'agentic': {
                'semantic_type': 'agent-state',
                'schema_scope': 'per-agent',
                'owner': 'agent-handler',
                'sensitivity': 'application-defined',
            }
        },
    )
    metadata_json: Mapped[dict] = mapped_column(
        'metadata',
        _json_document(),
        nullable=False,
        default=dict,
        comment=(
            'Caller-supplied process context. Intended to remain stable during execution; '
            'its keys depend on the caller and agent.'
        ),
        info={
            'agentic': {
                'semantic_type': 'process-metadata',
                'schema_scope': 'per-agent-or-caller',
                'owner': 'caller',
                'sensitivity': 'application-defined',
            }
        },
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(200),
        nullable=True,
        unique=True,
        comment=(
            'Caller-provided key that makes repeated process-submission requests return '
            'the same process when the request contents match.'
        ),
        info={
            'agentic': {
                'semantic_type': 'idempotency-key',
                'owner': 'caller',
                'sensitivity': 'internal',
                'not_a_secret': True,
            }
        },
    )
    request_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        comment='SHA-256 fingerprint used to detect reuse of an idempotency key for different input.',
        info={'agentic': {'semantic_type': 'request-fingerprint', 'owner': 'strands-postgres'}},
    )
    attempt: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        comment='Retry count for the current handler step; reset after a step commits.',
        info={'agentic': {'semantic_type': 'retry-counter', 'owner': 'strands-postgres'}},
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment='Earliest time this process may be claimed by a worker.',
        info={'agentic': {'semantic_type': 'next-eligible-time', 'owner': 'strands-postgres'}},
    )
    lease_token: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        nullable=True,
        comment='Fencing token for the worker currently holding this process lease.',
        info={
            'agentic': {
                'semantic_type': 'worker-lease-token',
                'owner': 'strands-postgres',
                'sensitivity': 'internal',
            }
        },
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment='Time after which another worker may recover a process with an expired lease.',
        info={'agentic': {'semantic_type': 'lease-expiry-time', 'owner': 'strands-postgres'}},
    )
    recovery_wakeup_pending: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default='false',
        comment='Whether a PgQue recovery notification has already been scheduled for this lease.',
        info={
            'agentic': {
                'semantic_type': 'queue-recovery-marker',
                'owner': 'strands-postgres-pgque-dispatch',
            }
        },
    )
    last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment='Most recent handler or execution error, truncated for storage.',
        info={
            'agentic': {
                'semantic_type': 'execution-error',
                'owner': 'strands-postgres',
                'sensitivity': 'may-contain-sensitive-data',
            }
        },
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment='Time this process stream was created.',
        info={'agentic': {'semantic_type': 'creation-time', 'owner': 'strands-postgres'}},
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment='Time the materialized process row was last changed.',
        info={'agentic': {'semantic_type': 'last-updated-time', 'owner': 'strands-postgres'}},
    )
    events: Mapped[list['AgentProcessEvent']] = relationship(
        back_populates='process', order_by='AgentProcessEvent.sequence'
    )


class AgentProcessEvent(Base):
    """Immutable event in a process stream, encoded as a protobuf-JSON document."""

    __tablename__ = 'agent_process_events'
    __table_args__ = {
        'comment': (
            'Append-only ordered process history. Each event includes event-specific data and '
            'a process snapshot so the stream head can be rebuilt.'
        ),
        'info': {
            'agentic': {
                'purpose': 'Audit and recovery history for agent_processes.',
                'ordering': 'process_id plus sequence',
                'owner': 'strands-postgres',
            }
        },
    }

    process_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey('agent_processes.id', ondelete='CASCADE'),
        primary_key=True,
        comment='Identifier of the process stream this event belongs to.',
        info={'agentic': {'semantic_type': 'process-identifier', 'owner': 'strands-postgres'}},
    )
    sequence: Mapped[int] = mapped_column(
        Integer,
        primary_key=True,
        comment='Monotonically increasing event position within this process stream.',
        info={'agentic': {'semantic_type': 'event-sequence', 'owner': 'strands-postgres'}},
    )
    event_type: Mapped[str] = mapped_column(
        String(160),
        nullable=False,
        comment='Name of the event emitted by the process manager or agent handler.',
        info={
            'agentic': {
                'semantic_type': 'event-type',
                'schema_scope': 'event-payload',
                'owner': 'process-manager-or-handler',
            }
        },
    )
    schema_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
        comment='Version of the serialized event payload schema.',
        info={'agentic': {'semantic_type': 'schema-version', 'owner': 'strands-postgres'}},
    )
    protojson: Mapped[dict] = mapped_column(
        _json_document(),
        nullable=False,
        comment=(
            'JSON-encoded event record containing a process snapshot and event-specific data. '
            'The data object schema depends on event_type and schema_version.'
        ),
        info={
            'agentic': {
                'semantic_type': 'event-record',
                'encoding': 'protojson-compatible-json',
                'schema_scope': 'event-type-and-version',
                'sensitivity': 'application-defined',
            }
        },
    )
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment='Time this event was committed to the process history.',
        info={'agentic': {'semantic_type': 'event-time', 'owner': 'strands-postgres'}},
    )
    process: Mapped[AgentProcess] = relationship(back_populates='events')
