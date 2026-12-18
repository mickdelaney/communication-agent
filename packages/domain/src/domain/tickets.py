"""Support-ticket queries and state transitions."""

import json
from collections.abc import Callable
from datetime import datetime
from hashlib import sha256
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from domain.models import IdempotencyReceipt, SupportTicket, SupportTicketEvent, TicketStatus


class TicketNotFoundError(LookupError):
    """The requested support ticket does not exist."""


class TicketStateError(ValueError):
    """The requested action is not valid for the ticket's current state."""


class TicketVersionConflictError(ValueError):
    """The ticket changed since the caller last read it."""


class IdempotencyConflictError(ValueError):
    """A key was reused for a different operation or request."""


def list_tickets(session: Session, status: TicketStatus | None = None) -> list[SupportTicket]:
    statement = select(SupportTicket).order_by(SupportTicket.created_at.desc())
    if status is not None:
        statement = statement.where(SupportTicket.status == status)
    return list(session.scalars(statement))


def get_ticket(session: Session, ticket_id: UUID) -> SupportTicket:
    ticket = session.get(SupportTicket, ticket_id)
    if ticket is None:
        raise TicketNotFoundError(ticket_id)
    return ticket


def submit_ticket(
    session: Session,
    *,
    customer_name: str,
    customer_email: str,
    subject: str,
    description: str,
    idempotency_key: str,
    task_run_id: UUID | None = None,
) -> dict[str, Any]:
    values = {
        'customer_name': customer_name,
        'customer_email': customer_email,
        'subject': subject,
        'description': description,
    }

    def command() -> dict[str, Any]:
        ticket = SupportTicket(**values)
        session.add(ticket)
        session.flush()
        _append_event(
            session,
            ticket,
            event_type='TicketSubmitted',
            task_run_id=task_run_id,
            idempotency_key=idempotency_key,
            changed_fields=list(values),
        )
        return ticket_response(ticket)

    return execute_idempotent(
        session,
        operation='support-ticket.submit',
        idempotency_key=idempotency_key,
        request=values,
        command=command,
    )


def amend_ticket(
    session: Session,
    ticket_id: UUID,
    *,
    expected_version: int,
    subject: str | None = None,
    description: str | None = None,
    idempotency_key: str,
    task_run_id: UUID | None = None,
) -> dict[str, Any]:
    request = {
        'ticket_id': str(ticket_id),
        'expected_version': expected_version,
        'subject': subject,
        'description': description,
    }

    def command() -> dict[str, Any]:
        ticket = get_ticket(session, ticket_id)
        _require_open(ticket)
        _require_version(ticket, expected_version)
        if subject is None and description is None:
            raise ValueError('Provide a new subject or description')
        if subject is not None:
            ticket.subject = subject
        if description is not None:
            ticket.description = description
        ticket.version += 1
        session.flush()
        _append_event(
            session,
            ticket,
            event_type='TicketAmended',
            task_run_id=task_run_id,
            idempotency_key=idempotency_key,
            changed_fields=[
                name
                for name, value in (('subject', subject), ('description', description))
                if value is not None
            ],
        )
        return ticket_response(ticket)

    return execute_idempotent(
        session,
        operation='support-ticket.amend',
        idempotency_key=idempotency_key,
        request=request,
        command=command,
    )


def cancel_ticket(
    session: Session,
    ticket_id: UUID,
    *,
    expected_version: int,
    idempotency_key: str,
    task_run_id: UUID | None = None,
) -> dict[str, Any]:
    request = {'ticket_id': str(ticket_id), 'expected_version': expected_version}

    def command() -> dict[str, Any]:
        ticket = get_ticket(session, ticket_id)
        if ticket.status == TicketStatus.CANCELLED:
            return ticket_response(ticket)
        _require_open(ticket)
        _require_version(ticket, expected_version)
        ticket.status = TicketStatus.CANCELLED
        ticket.version += 1
        session.flush()
        _append_event(
            session,
            ticket,
            event_type='TicketCancelled',
            task_run_id=task_run_id,
            idempotency_key=idempotency_key,
            changed_fields=['status'],
        )
        return ticket_response(ticket)

    return execute_idempotent(
        session,
        operation='support-ticket.cancel',
        idempotency_key=idempotency_key,
        request=request,
        command=command,
    )


def execute_idempotent(
    session: Session,
    *,
    operation: str,
    idempotency_key: str,
    request: dict[str, Any],
    command: Callable[[], dict[str, Any]],
) -> dict[str, Any]:
    """Commit a mutation and its replayable result in one database transaction."""
    if not idempotency_key or len(idempotency_key) > 200:
        raise ValueError('Idempotency key must contain 1 to 200 characters')
    request_hash = _request_hash(operation, request)
    try:
        with session.begin():
            existing = session.get(IdempotencyReceipt, idempotency_key)
            if existing is not None:
                return _existing_result(existing, operation, request_hash)
            result = command()
            session.add(
                IdempotencyReceipt(
                    idempotency_key=idempotency_key,
                    operation=operation,
                    request_hash=request_hash,
                    response_json=result,
                )
            )
        return result
    except IntegrityError as exc:
        session.rollback()
        existing = session.get(IdempotencyReceipt, idempotency_key)
        if existing is None:
            raise exc
        return _existing_result(existing, operation, request_hash)


def ticket_response(ticket: SupportTicket) -> dict[str, Any]:
    """Build the stable API result saved with a mutation receipt."""
    return {
        'id': str(ticket.id),
        'customer_name': ticket.customer_name,
        'customer_email': ticket.customer_email,
        'subject': ticket.subject,
        'description': ticket.description,
        'status': ticket.status.value,
        'version': ticket.version,
        'created_at': _isoformat(ticket.created_at),
        'updated_at': _isoformat(ticket.updated_at),
    }


def _append_event(
    session: Session,
    ticket: SupportTicket,
    *,
    event_type: str,
    task_run_id: UUID | None,
    idempotency_key: str,
    changed_fields: list[str],
) -> None:
    session.add(
        SupportTicketEvent(
            ticket_id=ticket.id,
            task_run_id=task_run_id,
            sequence=ticket.version,
            event_type=event_type,
            event_json={
                'actor': 'agent' if task_run_id else 'api-client',
                'changedFields': changed_fields,
                'idempotencyKey': idempotency_key,
                'taskRunId': str(task_run_id) if task_run_id else None,
                'version': ticket.version,
            },
        )
    )


def _existing_result(
    existing: IdempotencyReceipt, operation: str, request_hash: str
) -> dict[str, Any]:
    if existing.operation != operation or existing.request_hash != request_hash:
        raise IdempotencyConflictError(
            'Idempotency key was already used for a different operation or request'
        )
    return existing.response_json


def _request_hash(operation: str, request: dict[str, Any]) -> str:
    serialized = json.dumps(
        {'operation': operation, 'request': request},
        sort_keys=True,
        separators=(',', ':'),
    )
    return sha256(serialized.encode()).hexdigest()


def _isoformat(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _require_open(ticket: SupportTicket) -> None:
    if ticket.status != TicketStatus.OPEN:
        raise TicketStateError(f'Ticket {ticket.id} is {ticket.status.value} and cannot be changed')


def _require_version(ticket: SupportTicket, expected_version: int) -> None:
    if ticket.version != expected_version:
        raise TicketVersionConflictError(
            f'Ticket {ticket.id} is at version {ticket.version}, not {expected_version}'
        )
