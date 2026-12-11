"""Strands tools for support tickets; all persistence goes through the API."""

import json
import os
from contextlib import contextmanager
from contextvars import ContextVar, Token
from hashlib import sha256
from typing import Any

import requests
from strands import tool

_API_BASE_URL = os.getenv('DAPR_HTTP_ENDPOINT') or (
    'http://127.0.0.1:' + os.getenv('DAPR_HTTP_PORT', '3500')
)
_API_HEADERS = {'dapr-app-id': 'api', 'content-type': 'application/json'}
_IDEMPOTENCY_SCOPE: ContextVar[str | None] = ContextVar(
    'support_ticket_idempotency_scope', default=None
)


@contextmanager
def support_ticket_idempotency_scope(scope: str):
    """Give mutations stable idempotency keys across a retried agent process."""
    token: Token[str | None] = _IDEMPOTENCY_SCOPE.set(scope)
    try:
        yield
    finally:
        _IDEMPOTENCY_SCOPE.reset(token)


def _call_api(
    method: str,
    path: str,
    *,
    payload: dict[str, Any] | None = None,
    params: dict[str, str] | None = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    headers = dict(_API_HEADERS)
    scope = _IDEMPOTENCY_SCOPE.get()
    if scope and method.upper() in {'POST', 'PATCH', 'PUT', 'DELETE'}:
        encoded = json.dumps(payload or {}, sort_keys=True, separators=(',', ':'))
        operation = f'{method.upper()}:{path}:{encoded}'
        headers['Idempotency-Key'] = sha256(f'{scope}:{operation}'.encode()).hexdigest()
    response = requests.request(
        method,
        f'{_API_BASE_URL}/support/tickets{path}',
        json=payload,
        params=params,
        headers=headers,
        timeout=15,
    )
    try:
        body = response.json()
    except ValueError:
        body = {'detail': response.text}
    if not response.ok:
        return {
            'error': body.get('detail', 'Ticket API request failed'),
            'status_code': response.status_code,
        }
    return body


@tool
def list_support_tickets(status: str | None = None) -> list[dict[str, Any]] | dict[str, Any]:
    """List support tickets, optionally filtered to open or cancelled tickets."""
    params = {'status': status} if status else None
    result = _call_api('GET', '', params=params)
    return result


@tool
def get_support_ticket(ticket_id: str) -> dict[str, Any] | list[dict[str, Any]]:
    """Read one support ticket by its ID before amending or cancelling it."""
    return _call_api('GET', f'/{ticket_id}')


@tool
def submit_support_ticket(
    customer_name: str,
    customer_email: str,
    subject: str,
    description: str,
) -> dict[str, Any] | list[dict[str, Any]]:
    """Submit a new support ticket for a customer."""
    return _call_api(
        'POST',
        '',
        payload={
            'customer_name': customer_name,
            'customer_email': customer_email,
            'subject': subject,
            'description': description,
        },
    )


@tool
def amend_support_ticket(
    ticket_id: str,
    expected_version: int,
    subject: str | None = None,
    description: str | None = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    """Amend an open ticket. Read it first and pass its current version."""
    payload: dict[str, Any] = {'expected_version': expected_version}
    if subject is not None:
        payload['subject'] = subject
    if description is not None:
        payload['description'] = description
    return _call_api('PATCH', f'/{ticket_id}', payload=payload)


@tool
def cancel_support_ticket(
    ticket_id: str, expected_version: int
) -> dict[str, Any] | list[dict[str, Any]]:
    """Cancel an open ticket. Read it first and pass its current version."""
    return _call_api('POST', f'/{ticket_id}/cancel', payload={'expected_version': expected_version})


def support_ticket_tools() -> list[Any]:
    """Return the support-ticket tools for the demo agent."""
    return [
        list_support_tickets,
        get_support_ticket,
        submit_support_ticket,
        amend_support_ticket,
        cancel_support_ticket,
    ]
