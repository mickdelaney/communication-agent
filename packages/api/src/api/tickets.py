"""HTTP API for the support-ticket domain."""

from collections.abc import Iterator
from datetime import datetime
from uuid import UUID

from domain.db import SessionLocal
from domain.models import SupportTicket, TicketStatus
from domain.tickets import (
    IdempotencyConflictError,
    TicketNotFoundError,
    TicketStateError,
    TicketVersionConflictError,
    amend_ticket,
    cancel_ticket,
    get_ticket,
    list_tickets,
    submit_ticket,
)
from fastapi import APIRouter, Depends, Header, HTTPException, Query
from pydantic import BaseModel, ConfigDict, EmailStr, Field
from sqlalchemy.orm import Session

router = APIRouter(prefix='/support/tickets', tags=['support tickets'])


class TicketCreate(BaseModel):
    customer_name: str = Field(min_length=1, max_length=120)
    customer_email: EmailStr
    subject: str = Field(min_length=1, max_length=240)
    description: str = Field(min_length=1, max_length=20_000)


class TicketAmend(BaseModel):
    expected_version: int = Field(ge=1)
    subject: str | None = Field(default=None, min_length=1, max_length=240)
    description: str | None = Field(default=None, min_length=1, max_length=20_000)


class TicketCancel(BaseModel):
    expected_version: int = Field(ge=1)


class TicketResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    customer_name: str
    customer_email: str
    subject: str
    description: str
    status: TicketStatus
    version: int
    created_at: datetime
    updated_at: datetime


def get_session() -> Iterator[Session]:
    with SessionLocal() as session:
        yield session


@router.get('', response_model=list[TicketResponse])
def read_tickets(
    status: TicketStatus | None = Query(default=None), session: Session = Depends(get_session)
) -> list[SupportTicket]:
    return list_tickets(session, status)


@router.post('', response_model=TicketResponse, status_code=201)
def create_ticket(
    request: TicketCreate,
    session: Session = Depends(get_session),
    idempotency_key: str = Header(alias='Idempotency-Key', min_length=1, max_length=200),
    task_run_id: UUID | None = Header(default=None, alias='X-Task-Run-ID'),
) -> dict[str, object]:
    try:
        return submit_ticket(
            session,
            customer_name=request.customer_name,
            customer_email=str(request.customer_email),
            subject=request.subject,
            description=request.description,
            idempotency_key=idempotency_key,
            task_run_id=task_run_id,
        )
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get('/{ticket_id}', response_model=TicketResponse)
def read_ticket(ticket_id: UUID, session: Session = Depends(get_session)) -> SupportTicket:
    try:
        return get_ticket(session, ticket_id)
    except TicketNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Support ticket not found') from exc


@router.patch('/{ticket_id}', response_model=TicketResponse)
def update_ticket(
    ticket_id: UUID,
    request: TicketAmend,
    session: Session = Depends(get_session),
    idempotency_key: str = Header(alias='Idempotency-Key', min_length=1, max_length=200),
    task_run_id: UUID | None = Header(default=None, alias='X-Task-Run-ID'),
) -> dict[str, object]:
    try:
        return amend_ticket(
            session,
            ticket_id,
            expected_version=request.expected_version,
            subject=request.subject,
            description=request.description,
            idempotency_key=idempotency_key,
            task_run_id=task_run_id,
        )
    except TicketNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Support ticket not found') from exc
    except TicketVersionConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except TicketStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post('/{ticket_id}/cancel', response_model=TicketResponse)
def close_ticket(
    ticket_id: UUID,
    request: TicketCancel,
    session: Session = Depends(get_session),
    idempotency_key: str = Header(alias='Idempotency-Key', min_length=1, max_length=200),
    task_run_id: UUID | None = Header(default=None, alias='X-Task-Run-ID'),
) -> dict[str, object]:
    try:
        return cancel_ticket(
            session,
            ticket_id,
            expected_version=request.expected_version,
            idempotency_key=idempotency_key,
            task_run_id=task_run_id,
        )
    except TicketNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Support ticket not found') from exc
    except TicketVersionConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except TicketStateError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
