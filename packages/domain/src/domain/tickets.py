"""Support-ticket use cases and lifecycle rules."""

import json
from hashlib import sha256
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from domain.models import SupportTicket, TicketCreationReceipt, TicketStatus


class TicketNotFoundError(LookupError):
    """The requested support ticket does not exist."""


class TicketStateError(ValueError):
    """The requested action is not valid for the ticket's current state."""


class TicketVersionConflictError(ValueError):
    """The ticket changed since the caller last read it."""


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
    idempotency_key: str | None = None,
) -> SupportTicket:
    values = {
        'customer_name': customer_name,
        'customer_email': customer_email,
        'subject': subject,
        'description': description,
    }
    request_hash = sha256(
        json.dumps(values, sort_keys=True, separators=(',', ':')).encode()
    ).hexdigest()
    if idempotency_key:
        existing = session.get(TicketCreationReceipt, idempotency_key)
        if existing is not None:
            if existing.request_hash != request_hash:
                raise ValueError('Idempotency key was already used for a different ticket request')
            return get_ticket(session, existing.ticket_id)

    ticket = SupportTicket(
        customer_name=customer_name,
        customer_email=customer_email,
        subject=subject,
        description=description,
    )
    session.add(ticket)
    try:
        session.flush()
        if idempotency_key:
            session.add(
                TicketCreationReceipt(
                    idempotency_key=idempotency_key,
                    request_hash=request_hash,
                    ticket_id=ticket.id,
                )
            )
        session.commit()
    except IntegrityError as exc:
        session.rollback()
        if not idempotency_key:
            raise
        existing = session.get(TicketCreationReceipt, idempotency_key)
        if existing is None:
            raise exc
        if existing.request_hash != request_hash:
            raise ValueError(
                'Idempotency key was already used for a different ticket request'
            ) from exc
        return get_ticket(session, existing.ticket_id)
    session.refresh(ticket)
    return ticket


def amend_ticket(
    session: Session,
    ticket_id: UUID,
    *,
    expected_version: int,
    subject: str | None = None,
    description: str | None = None,
) -> SupportTicket:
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
    session.commit()
    session.refresh(ticket)
    return ticket


def cancel_ticket(session: Session, ticket_id: UUID, *, expected_version: int) -> SupportTicket:
    ticket = get_ticket(session, ticket_id)
    if ticket.status == TicketStatus.CANCELLED:
        return ticket
    _require_open(ticket)
    _require_version(ticket, expected_version)
    ticket.status = TicketStatus.CANCELLED
    ticket.version += 1
    session.commit()
    session.refresh(ticket)
    return ticket


def _require_open(ticket: SupportTicket) -> None:
    if ticket.status != TicketStatus.OPEN:
        raise TicketStateError(f'Ticket {ticket.id} is {ticket.status.value} and cannot be changed')


def _require_version(ticket: SupportTicket, expected_version: int) -> None:
    if ticket.version != expected_version:
        raise TicketVersionConflictError(
            f'Ticket {ticket.id} is at version {ticket.version}, not {expected_version}'
        )
