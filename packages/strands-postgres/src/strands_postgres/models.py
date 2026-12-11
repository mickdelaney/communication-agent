"""PostgreSQL stream and event tables for agent processes."""

from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import JSON, DateTime, ForeignKey, Index, Integer, String, Text, Uuid, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def _json_document() -> JSON:
    """Use PostgreSQL JSONB in production and standard JSON for isolated unit tests."""
    return JSON().with_variant(JSONB, 'postgresql')


class ProcessStatus(StrEnum):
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
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    agent_name: Mapped[str] = mapped_column(String(120), nullable=False)
    session_id: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    current_state: Mapped[dict] = mapped_column(_json_document(), nullable=False, default=dict)
    metadata_json: Mapped[dict] = mapped_column(
        'metadata', _json_document(), nullable=False, default=dict
    )
    idempotency_key: Mapped[str | None] = mapped_column(String(200), nullable=True, unique=True)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    lease_token: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )
    events: Mapped[list['AgentProcessEvent']] = relationship(
        back_populates='process', order_by='AgentProcessEvent.sequence'
    )


class AgentProcessEvent(Base):
    """Immutable event in a process stream, encoded as a protobuf-JSON document."""

    __tablename__ = 'agent_process_events'

    process_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey('agent_processes.id', ondelete='CASCADE'), primary_key=True
    )
    sequence: Mapped[int] = mapped_column(Integer, primary_key=True)
    event_type: Mapped[str] = mapped_column(String(160), nullable=False)
    schema_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    protojson: Mapped[dict] = mapped_column(_json_document(), nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    process: Mapped[AgentProcess] = relationship(back_populates='events')
