"""Application-owned task-run records and append-only lifecycle events."""

from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from domain.models import AgentTaskRun, AgentTaskRunEvent, TaskRunStatus


class TaskRunNotFoundError(LookupError):
    """The requested task run does not exist."""


def create_task_run(session: Session, *, session_id: str, user_message: str) -> AgentTaskRun:
    run = AgentTaskRun(
        session_id=session_id,
        user_message=user_message,
        status=TaskRunStatus.QUEUED,
    )
    session.add(run)
    session.flush()
    append_task_run_event(session, run.id, 'TaskRunAccepted', {'status': run.status.value})
    session.commit()
    session.refresh(run)
    return run


def get_task_run(session: Session, task_run_id: UUID) -> AgentTaskRun:
    run = session.get(AgentTaskRun, task_run_id)
    if run is None:
        raise TaskRunNotFoundError(str(task_run_id))
    return run


def list_task_run_events(session: Session, task_run_id: UUID) -> list[AgentTaskRunEvent]:
    get_task_run(session, task_run_id)
    statement = (
        select(AgentTaskRunEvent)
        .where(AgentTaskRunEvent.task_run_id == task_run_id)
        .order_by(AgentTaskRunEvent.sequence)
    )
    return list(session.scalars(statement))


def update_task_run(
    session: Session,
    task_run_id: UUID,
    *,
    status: TaskRunStatus,
    event_type: str,
    event_data: dict[str, Any],
    response: dict[str, Any] | None = None,
) -> AgentTaskRun:
    run = get_task_run(session, task_run_id)
    run.status = status
    if response is not None:
        run.response_json = response
    append_task_run_event(session, task_run_id, event_type, event_data)
    session.commit()
    session.refresh(run)
    return run


def append_task_run_event(
    session: Session,
    task_run_id: UUID,
    event_type: str,
    event_data: dict[str, Any],
) -> AgentTaskRunEvent:
    run = session.scalar(
        select(AgentTaskRun).where(AgentTaskRun.id == task_run_id).with_for_update()
    )
    if run is None:
        raise TaskRunNotFoundError(str(task_run_id))
    sequence = session.scalar(
        select(func.coalesce(func.max(AgentTaskRunEvent.sequence), 0)).where(
            AgentTaskRunEvent.task_run_id == task_run_id
        )
    )
    event = AgentTaskRunEvent(
        task_run_id=task_run_id,
        sequence=int(sequence or 0) + 1,
        event_type=event_type,
        event_json=event_data,
    )
    session.add(event)
    return event
