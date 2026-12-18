"""Unit tests for the API-owned keyed mutation contract."""

from collections.abc import Iterator

import pytest
from domain.models import Base, IdempotencyReceipt, SupportTicket, SupportTicketEvent
from domain.tickets import IdempotencyConflictError, submit_ticket
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session


@pytest.fixture
def session() -> Iterator[Session]:
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    with Session(engine) as db_session:
        yield db_session
    engine.dispose()


def _submit(session: Session, *, key: str, subject: str = 'Cannot sign in') -> dict[str, object]:
    return submit_ticket(
        session,
        customer_name='Example Customer',
        customer_email='customer@example.test',
        subject=subject,
        description='The sign-in page returns an error.',
        idempotency_key=key,
    )


def test_retry_with_same_key_returns_original_mutation(session: Session) -> None:
    first = _submit(session, key='request-123')
    retry = _submit(session, key='request-123')

    assert retry == first
    assert session.scalar(select(func.count()).select_from(SupportTicket)) == 1
    assert session.scalar(select(func.count()).select_from(SupportTicketEvent)) == 1
    assert session.scalar(select(func.count()).select_from(IdempotencyReceipt)) == 1


def test_reusing_key_for_different_request_is_rejected(session: Session) -> None:
    _submit(session, key='request-123')

    with pytest.raises(IdempotencyConflictError):
        _submit(session, key='request-123', subject='Different request')

    assert session.scalar(select(func.count()).select_from(SupportTicket)) == 1
