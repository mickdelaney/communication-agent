"""MCP tools exposed by the support-ticket API."""

import os
from typing import Any
from uuid import UUID

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

_allowed_hosts = os.getenv('API_MCP_ALLOWED_HOSTS', 'api:8000,localhost:8000,127.0.0.1:8000')
mcp = FastMCP(
    'Support Desk API',
    json_response=True,
    streamable_http_path='/',
    transport_security=TransportSecuritySettings(
        allowed_hosts=[host.strip() for host in _allowed_hosts.split(',') if host.strip()]
    ),
)
_API_URL = os.getenv('API_HTTP_URL', 'http://127.0.0.1:8000').rstrip('/')


async def _request(
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    params: dict[str, str] | None = None,
    idempotency_key: str | None = None,
    task_run_id: UUID | None = None,
) -> Any:
    headers: dict[str, str] = {}
    if idempotency_key is not None:
        headers['Idempotency-Key'] = idempotency_key
    if task_run_id is not None:
        headers['X-Task-Run-ID'] = str(task_run_id)
    async with httpx.AsyncClient(base_url=_API_URL, timeout=15) as client:
        response = await client.request(method, path, json=body, params=params, headers=headers)
    if not response.is_success:
        raise ValueError(f'API returned {response.status_code}: {response.text}')
    return response.json()


@mcp.tool()
async def list_support_tickets(status: str | None = None) -> Any:
    """List support tickets, optionally filtering by status."""
    params = {'status': status} if status else None
    return await _request('GET', '/support/tickets', params=params)


@mcp.tool()
async def get_support_ticket(ticket_id: UUID) -> Any:
    """Read one support ticket by its ID."""
    return await _request('GET', f'/support/tickets/{ticket_id}')


@mcp.tool()
async def submit_support_ticket(
    customer_name: str,
    customer_email: str,
    subject: str,
    description: str,
    idempotency_key: str,
    task_run_id: UUID,
) -> Any:
    """Submit a support ticket using the caller's stable idempotency key."""
    return await _request(
        'POST',
        '/support/tickets',
        body={
            'customer_name': customer_name,
            'customer_email': customer_email,
            'subject': subject,
            'description': description,
        },
        idempotency_key=idempotency_key,
        task_run_id=task_run_id,
    )


@mcp.tool()
async def amend_support_ticket(
    ticket_id: UUID,
    expected_version: int,
    idempotency_key: str,
    task_run_id: UUID,
    subject: str | None = None,
    description: str | None = None,
) -> Any:
    """Amend an open ticket with an explicit key for this intended effect."""
    body: dict[str, Any] = {'expected_version': expected_version}
    if subject is not None:
        body['subject'] = subject
    if description is not None:
        body['description'] = description
    return await _request(
        'PATCH',
        f'/support/tickets/{ticket_id}',
        body=body,
        idempotency_key=idempotency_key,
        task_run_id=task_run_id,
    )


@mcp.tool()
async def cancel_support_ticket(
    ticket_id: UUID,
    expected_version: int,
    idempotency_key: str,
    task_run_id: UUID,
) -> Any:
    """Cancel an open ticket using the version read by the caller."""
    return await _request(
        'POST',
        f'/support/tickets/{ticket_id}/cancel',
        body={'expected_version': expected_version},
        idempotency_key=idempotency_key,
        task_run_id=task_run_id,
    )
