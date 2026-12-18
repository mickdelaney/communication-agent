"""Public HTTP API and MCP server for the support-ticket example."""

import logging
import os
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import requests
import uvicorn
from domain.db import SessionLocal, initialize_database
from domain.models import TaskRunStatus, TicketStatus
from domain.task_runs import (
    TaskRunNotFoundError,
    create_task_run,
    get_task_run,
    list_task_run_events,
    update_task_run,
)
from domain.tickets import TicketNotFoundError, get_ticket
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from service_telemetry import configure_telemetry

from .mcp_server import mcp as ticket_mcp
from .tickets import router as tickets_router

logger = logging.getLogger(__name__)
DAPR_HTTP_ENDPOINT = os.getenv('DAPR_HTTP_ENDPOINT') or (
    os.getenv('BASE_URL', 'http://localhost') + ':' + os.getenv('DAPR_HTTP_PORT', '3500')
)
AGENT_HEADERS = {'dapr-app-id': 'agent', 'content-type': 'application/json'}


@asynccontextmanager
async def lifespan(_: FastAPI):
    initialize_database()
    async with ticket_mcp.session_manager.run():
        yield


app = FastAPI(title='Support Desk API', lifespan=lifespan)
configure_telemetry(app, service_name='api', instrument_requests=True)
app.include_router(tickets_router)
app.mount('/mcp', ticket_mcp.streamable_http_app())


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


def invoke_agent(endpoint: str, *, method: str, payload: dict[str, Any] | None = None) -> Any:
    try:
        response = requests.request(
            method,
            f'{DAPR_HTTP_ENDPOINT}{endpoint}',
            json=payload,
            headers=AGENT_HEADERS,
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
            status_code=503, detail='Could not deliver request to the agent app'
        ) from exc


@app.get('/health')
def health_check() -> dict[str, str]:
    return {'status': 'healthy'}


@app.post('/chat', status_code=202)
def start_chat(request: ChatRequest) -> dict[str, str]:
    task = request.message
    if request.ticketId is not None:
        try:
            with SessionLocal() as session:
                get_ticket(session, request.ticketId)
        except TicketNotFoundError as exc:
            raise HTTPException(status_code=404, detail='Support ticket not found') from exc
        task = (
            f'The user selected support ticket {request.ticketId}. Read it using the '
            f'get_support_ticket tool before acting.\\n\\nUser message: {request.message}'
        )

    with SessionLocal() as session:
        run = create_task_run(session, session_id=request.sessionId, user_message=request.message)
    try:
        workflow = invoke_agent(
            '/agent/run',
            method='POST',
            payload={
                'task_run_id': str(run.id),
                'session_id': request.sessionId,
                'task': task,
            },
        )
    except HTTPException as exc:
        with SessionLocal() as session:
            update_task_run(
                session,
                run.id,
                status=TaskRunStatus.FAILED,
                event_type='WorkflowScheduleFailed',
                event_data={'http_status': exc.status_code},
            )
        raise
    with SessionLocal() as session:
        update_task_run(
            session,
            run.id,
            status=TaskRunStatus.RUNNING,
            event_type='WorkflowScheduled',
            event_data={'workflow_id': workflow.get('workflowId')},
        )
    return {'taskRunId': str(run.id), **workflow}


@app.post('/chat/process-manager', status_code=202)
def start_chat_with_process_manager(
    request: ChatRequest,
    idempotency_key: str = Header(alias='Idempotency-Key', min_length=1, max_length=200),
) -> dict[str, Any]:
    """Run the support assistant using the PostgreSQL process-manager adapter."""
    task = request.message
    if request.ticketId is not None:
        try:
            with SessionLocal() as session:
                get_ticket(session, request.ticketId)
        except TicketNotFoundError as exc:
            raise HTTPException(status_code=404, detail='Support ticket not found') from exc
        task = (
            f'The user selected support ticket {request.ticketId}. Read it using the '
            f'get_support_ticket tool before acting.\\n\\nUser message: {request.message}'
        )
    return invoke_agent(
        '/agent/processes',
        method='POST',
        payload={
            'task': task,
            'session_id': request.sessionId,
            'agent_name': 'support-assistant',
            'metadata': {'ticket_id': str(request.ticketId) if request.ticketId else None},
            'idempotency_key': idempotency_key,
        },
    )


@app.get('/workflows/{workflow_id}')
def workflow_status(workflow_id: str) -> dict[str, Any]:
    status = invoke_agent(f'/agent/run/{workflow_id}', method='GET')
    if status.get('status') in {'completed', 'failed'}:
        task_run_id = status.get('taskRunId')
        if task_run_id:
            with SessionLocal() as session:
                try:
                    current = get_task_run(session, UUID(str(task_run_id)))
                except TaskRunNotFoundError:
                    return status
                desired = (
                    TaskRunStatus.COMPLETED
                    if status['status'] == 'completed'
                    else TaskRunStatus.FAILED
                )
                if current.status != desired:
                    update_task_run(
                        session,
                        current.id,
                        status=desired,
                        event_type='WorkflowCompleted'
                        if desired == TaskRunStatus.COMPLETED
                        else 'WorkflowFailed',
                        event_data={'workflow_id': workflow_id},
                        response={'reply': status.get('reply', '')}
                        if desired == TaskRunStatus.COMPLETED
                        else None,
                    )
    return status


@app.get('/agent-processes/{process_id}')
def agent_process_status(process_id: UUID) -> dict[str, Any]:
    return invoke_agent(f'/agent/processes/{process_id}', method='GET')


@app.get('/agent-processes/{process_id}/events')
def agent_process_events(process_id: UUID) -> list[dict[str, Any]]:
    return invoke_agent(f'/agent/processes/{process_id}/events', method='GET')


@app.post('/dev/chaos/tasks', status_code=202)
def start_chaos_task(request: ChaosTaskRequest) -> dict[str, str]:
    if os.getenv('ENABLE_CHAOS_TESTS', '').lower() != 'true':
        raise HTTPException(status_code=404, detail='Chaos test endpoint is disabled')
    try:
        with SessionLocal() as session:
            ticket = get_ticket(session, request.ticketId)
    except TicketNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Support ticket not found') from exc
    if ticket.status != TicketStatus.OPEN:
        raise HTTPException(status_code=409, detail='Only open tickets can be used for triage')
    return invoke_agent(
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
def chaos_task_status(workflow_id: str) -> dict[str, Any]:
    if os.getenv('ENABLE_CHAOS_TESTS', '').lower() != 'true':
        raise HTTPException(status_code=404, detail='Chaos test endpoint is disabled')
    return invoke_agent(f'/agent/chaos/{workflow_id}', method='GET')


@app.post('/dev/chaos/process-manager/tasks', status_code=202)
def start_process_manager_triage(
    request: ProcessManagerTriageRequest,
    idempotency_key: str = Header(alias='Idempotency-Key', min_length=1, max_length=200),
) -> dict[str, str]:
    if os.getenv('ENABLE_CHAOS_TESTS', '').lower() != 'true':
        raise HTTPException(status_code=404, detail='Chaos test endpoint is disabled')
    try:
        with SessionLocal() as session:
            ticket = get_ticket(session, request.ticketId)
    except TicketNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Support ticket not found') from exc
    if ticket.status != TicketStatus.OPEN:
        raise HTTPException(status_code=409, detail='Only open tickets can be used for triage')
    initial_state = {
        'ticket': {
            'ticket_id': str(ticket.id),
            'subject': ticket.subject,
            'description': ticket.description,
        },
        'step_number': 1,
        'completed_steps': [],
        'final_analysis': None,
    }
    return invoke_agent(
        '/agent/processes',
        method='POST',
        payload={
            'agent_name': 'support-ticket-triage',
            'session_id': request.sessionId,
            'initial_state': initial_state,
            'metadata': {
                'ticket_id': str(ticket.id),
                'fault_step': request.faultStep,
                'delay_seconds': request.delaySeconds,
                'post_model_delay_seconds': request.postModelDelaySeconds,
            },
            'idempotency_key': idempotency_key,
        },
    )


@app.get('/task-runs/{task_run_id}')
def read_task_run(task_run_id: UUID) -> dict[str, Any]:
    with SessionLocal() as session:
        try:
            run = get_task_run(session, task_run_id)
        except TaskRunNotFoundError as exc:
            raise HTTPException(status_code=404, detail='Task run not found') from exc
        return {
            'id': str(run.id),
            'sessionId': run.session_id,
            'status': run.status.value,
            'result': run.response_json,
            'createdAt': run.created_at.isoformat() if run.created_at else None,
        }


@app.get('/task-runs/{task_run_id}/events')
def read_task_run_events(task_run_id: UUID) -> list[dict[str, Any]]:
    with SessionLocal() as session:
        try:
            events = list_task_run_events(session, task_run_id)
        except TaskRunNotFoundError as exc:
            raise HTTPException(status_code=404, detail='Task run not found') from exc
        return [
            {
                'sequence': event.sequence,
                'type': event.event_type,
                'data': event.event_json,
                'recordedAt': event.recorded_at.isoformat() if event.recorded_at else None,
            }
            for event in events
        ]


def main() -> None:
    uvicorn.run(app, host='0.0.0.0', port=int(os.environ.get('PORT', 8000)))


if __name__ == '__main__':
    main()
