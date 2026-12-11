import logging
import os
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import requests
import uvicorn
from domain.db import SessionLocal, initialize_database
from domain.models import TicketStatus
from domain.tickets import TicketNotFoundError, get_ticket
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from service_telemetry import configure_telemetry

from .support_triage_process import initial_support_triage_state
from .tickets import router as tickets_router

logger = logging.getLogger(__name__)

base_url = os.getenv('DAPR_HTTP_ENDPOINT') or (
    os.getenv('BASE_URL', 'http://localhost') + ':' + os.getenv('DAPR_HTTP_PORT', '3500')
)

# Dapr resolves the target app from this header.
agent_headers = {'dapr-app-id': 'agent', 'content-type': 'application/json'}


@asynccontextmanager
async def lifespan(_: FastAPI):
    initialize_database()
    yield


app = FastAPI(title='Communication API', lifespan=lifespan)
configure_telemetry(app, service_name='api', instrument_requests=True)
app.include_router(tickets_router)


class ChatRequest(BaseModel):
    sessionId: str = Field(min_length=1, max_length=128)
    message: str = Field(min_length=1, max_length=20_000)
    ticketId: UUID | None = None


class ChaosTaskRequest(BaseModel):
    ticketId: UUID
    delaySeconds: int = Field(default=15, ge=5, le=90)
    postModelDelaySeconds: int = Field(default=0, ge=0, le=60)


class ProcessManagerTriageRequest(BaseModel):
    ticketId: UUID
    sessionId: str = Field(min_length=1, max_length=128)
    faultStep: int = Field(default=1, ge=1, le=4)
    delaySeconds: int = Field(default=10, ge=0, le=60)
    postModelDelaySeconds: int = Field(default=0, ge=0, le=60)


def invoke_agent(path: str, *, method: str, payload: dict[str, Any] | None = None) -> Any:
    """Call the internal Strands app through Dapr service invocation."""
    return invoke_agent_endpoint(f'/agent/run{path}', method=method, payload=payload)


def invoke_agent_endpoint(
    endpoint: str,
    *,
    method: str,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> Any:
    try:
        response = requests.request(
            method,
            f'{base_url}{endpoint}',
            json=payload,
            headers={**agent_headers, **(headers or {})},
            timeout=30,
        )
        response.raise_for_status()
        return response.json()
    except requests.HTTPError as exc:
        response = exc.response
        if response is None:
            raise HTTPException(
                status_code=503, detail='The agent app returned an empty error response'
            ) from exc
        try:
            body = response.json()
            detail = body.get('detail', response.text)
        except ValueError:
            detail = response.text
        raise HTTPException(status_code=response.status_code, detail=detail) from exc
    except requests.RequestException as exc:
        logger.exception('Could not deliver request to the agent app')
        raise HTTPException(
            status_code=503,
            detail='Could not deliver request to the agent app',
        ) from exc


@app.get('/health')
def health_check():
    """Health check endpoint for the load balancer."""
    return {'status': 'healthy'}


@app.post('/chat', status_code=202)
def start_chat(request: ChatRequest):
    task = request.message
    if request.ticketId is not None:
        try:
            with SessionLocal() as session:
                get_ticket(session, request.ticketId)
        except TicketNotFoundError as exc:
            raise HTTPException(status_code=404, detail='Support ticket not found') from exc
        task = (
            f'The user selected support ticket {request.ticketId}. Read it using the '
            f'get_support_ticket tool before acting.\n\nUser message: {request.message}'
        )
    return invoke_agent('', method='POST', payload={'session_id': request.sessionId, 'task': task})


@app.post('/chat/process-manager', status_code=202)
def start_chat_with_process_manager(
    request: ChatRequest,
    idempotency_key: str | None = Header(default=None, alias='Idempotency-Key'),
):
    """Start the same support assistant turn using the PostgreSQL process manager."""
    task = request.message
    if request.ticketId is not None:
        try:
            with SessionLocal() as session:
                get_ticket(session, request.ticketId)
        except TicketNotFoundError as exc:
            raise HTTPException(status_code=404, detail='Support ticket not found') from exc
        task = (
            f'The user selected support ticket {request.ticketId}. Read it using the '
            f'get_support_ticket tool before acting.\n\nUser message: {request.message}'
        )
    headers = {'Idempotency-Key': idempotency_key} if idempotency_key else None
    return invoke_agent_endpoint(
        '/agent/processes',
        method='POST',
        payload={
            'task': task,
            'session_id': request.sessionId,
            'agent_name': 'support-assistant',
            'metadata': {'ticket_id': str(request.ticketId) if request.ticketId else None},
        },
        headers=headers,
    )


@app.get('/workflows/{workflow_id}')
def workflow_status(workflow_id: str):
    return invoke_agent(f'/{workflow_id}', method='GET')


@app.get('/agent-processes/{process_id}')
def agent_process_status(process_id: UUID):
    return invoke_agent_endpoint(f'/agent/processes/{process_id}', method='GET')


@app.get('/agent-processes/{process_id}/events')
def agent_process_events(process_id: UUID):
    return invoke_agent_endpoint(f'/agent/processes/{process_id}/events', method='GET')


@app.post('/dev/chaos/tasks', status_code=202)
def start_chaos_task(request: ChaosTaskRequest):
    if os.getenv('ENABLE_CHAOS_TESTS', '').lower() != 'true':
        raise HTTPException(status_code=404, detail='Chaos test endpoint is disabled')
    try:
        with SessionLocal() as session:
            ticket = get_ticket(session, request.ticketId)
    except TicketNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Support ticket not found') from exc
    if ticket.status != TicketStatus.OPEN:
        raise HTTPException(status_code=409, detail='Only open tickets can be used for triage')
    return invoke_agent_endpoint(
        '/agent/chaos',
        method='POST',
        payload={
            'ticket_id': str(ticket.id),
            'subject': ticket.subject,
            'description': ticket.description,
            'delay_seconds': request.delaySeconds,
            'post_model_delay_seconds': request.postModelDelaySeconds,
        },
    )


@app.get('/dev/chaos/tasks/{workflow_id}')
def chaos_task_status(workflow_id: str):
    if os.getenv('ENABLE_CHAOS_TESTS', '').lower() != 'true':
        raise HTTPException(status_code=404, detail='Chaos test endpoint is disabled')
    return invoke_agent_endpoint(f'/agent/chaos/{workflow_id}', method='GET')


@app.post('/dev/chaos/process-manager/tasks', status_code=202)
def start_process_manager_triage(
    request: ProcessManagerTriageRequest,
    idempotency_key: str | None = Header(default=None, alias='Idempotency-Key'),
):
    """Start a multi-step, read-only Strands run against the PostgreSQL adapter."""
    if os.getenv('ENABLE_CHAOS_TESTS', '').lower() != 'true':
        raise HTTPException(status_code=404, detail='Chaos test endpoint is disabled')
    try:
        with SessionLocal() as session:
            ticket = get_ticket(session, request.ticketId)
    except TicketNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Support ticket not found') from exc
    if ticket.status != TicketStatus.OPEN:
        raise HTTPException(status_code=409, detail='Only open tickets can be used for triage')
    return invoke_agent_endpoint(
        '/agent/processes',
        method='POST',
        payload={
            'agent_name': 'support-ticket-triage',
            'session_id': request.sessionId,
            'initial_state': initial_support_triage_state(
                {
                    'ticket_id': str(ticket.id),
                    'subject': ticket.subject,
                    'description': ticket.description,
                }
            ),
            'metadata': {
                'ticket_id': str(ticket.id),
                'fault_step': request.faultStep,
                'delay_seconds': request.delaySeconds,
                'post_model_delay_seconds': request.postModelDelaySeconds,
            },
        },
        headers={'Idempotency-Key': idempotency_key} if idempotency_key else None,
    )


def main() -> None:
    # Get port from environment variable or default to 8000
    port = int(os.environ.get('PORT', 8000))
    uvicorn.run(app, host='0.0.0.0', port=port)


if __name__ == '__main__':
    main()
