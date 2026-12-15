"""SQLAlchemy ORM models for the support-ticket demo."""

from datetime import datetime
from enum import StrEnum
from uuid import UUID, uuid4

from sqlalchemy import JSON, DateTime, Enum, ForeignKey, String, Text, UniqueConstraint, Uuid, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class TicketStatus(StrEnum):
    OPEN = 'open'
    CANCELLED = 'cancelled'


class TaskRunStatus(StrEnum):
    QUEUED = 'queued'
    RUNNING = 'running'
    WAITING_FOR_APPROVAL = 'waiting_for_approval'
    COMPLETED = 'completed'
    FAILED = 'failed'


class Base(DeclarativeBase):
    pass


class SupportTicket(Base):
    __tablename__ = 'support_tickets'

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    customer_name: Mapped[str] = mapped_column(String(120))
    customer_email: Mapped[str] = mapped_column(String(320), index=True)
    subject: Mapped[str] = mapped_column(String(240))
    description: Mapped[str] = mapped_column(Text)
    status: Mapped[TicketStatus] = mapped_column(
        Enum(
            TicketStatus,
            name='support_ticket_status',
            native_enum=False,
            create_constraint=True,
            values_callable=lambda statuses: [status.value for status in statuses],
        ),
        default=TicketStatus.OPEN,
        nullable=False,
        index=True,
    )
    version: Mapped[int] = mapped_column(default=1, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class SupportTicketEvent(Base):
    """Append-only account of each committed ticket mutation."""

    __tablename__ = 'support_ticket_events'
    __table_args__ = (UniqueConstraint('ticket_id', 'sequence'),)

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    ticket_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey('support_tickets.id'), nullable=False, index=True
    )
    task_run_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True, index=True)
    sequence: Mapped[int] = mapped_column(nullable=False)
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    event_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class AgentTaskRun(Base):
    """Application-owned task run and result, separate from Dapr workflow history."""

    __tablename__ = 'agent_task_runs'

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    session_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    user_message: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[TaskRunStatus] = mapped_column(
        Enum(
            TaskRunStatus,
            name='agent_task_run_status',
            native_enum=False,
            create_constraint=True,
            values_callable=lambda statuses: [status.value for status in statuses],
        ),
        default=TaskRunStatus.QUEUED,
        nullable=False,
        index=True,
    )
    response_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class AgentTaskRunEvent(Base):
    """Append-only task-run lifecycle and execution evidence."""

    __tablename__ = 'agent_task_run_events'
    __table_args__ = (UniqueConstraint('task_run_id', 'sequence'),)

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    task_run_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey('agent_task_runs.id'), nullable=False, index=True
    )
    sequence: Mapped[int] = mapped_column(nullable=False)
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    event_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class IdempotencyReceipt(Base):
    """Durable API result for one keyed mutation."""

    __tablename__ = 'api_idempotency_receipts'

    idempotency_key: Mapped[str] = mapped_column(String(200), primary_key=True)
    operation: Mapped[str] = mapped_column(String(160), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    response_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
