"""Support agent service with PostgreSQL execution and a retained Dapr experiment."""

import logging
import os
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

from domain.db import engine
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from service_telemetry import configure_telemetry
from strands_dapr import DaprStrandsRuntime, RuntimeNotStartedError, WorkflowNotFoundError
from strands_governance import AgentLTLHooks
from strands_postgres import AgentProcessNotFoundError, AgentProcessRuntime, DuplicateProcessError

from .support_assistant_process import SYSTEM_PROMPT, support_assistant_process_handler
from .support_ticket_tools import support_ticket_tools
from .support_triage_process import SUPPORT_TRIAGE_AGENT, support_triage_transition

logger = logging.getLogger(__name__)
runtime = DaprStrandsRuntime(
    hooks_factory=lambda: [AgentLTLHooks()],
    tools_factory=support_ticket_tools,
    system_prompt=SYSTEM_PROMPT,
)

# Dapr Workflow endpoints remain available for the comparison experiment.
# PostgreSQL process handlers are registered independently below.
process_runtime = AgentProcessRuntime(
    engine=engine,
    agents={
        'support-assistant': support_assistant_process_handler,
        SUPPORT_TRIAGE_AGENT: support_triage_transition,
    },
    dispatch_backend=os.getenv('PROCESS_MANAGER_DISPATCH', 'poll'),
    worker_count=int(
        os.getenv(
            'AGENT_PROCESS_WORKERS',
            '4' if os.getenv('PROCESS_MANAGER_DISPATCH', 'poll') == 'pgque' else '1',
        )
    ),
    partition_count=int(os.getenv('AGENT_PROCESS_PARTITIONS', '16')),
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    runtime.start()
    process_runtime.start()
    configure_telemetry(app, service_name='agent')
    try:
        yield
    finally:
        process_runtime.stop()
        runtime.stop()


app = FastAPI(title='Support Assistant Worker', lifespan=lifespan)


class TurnRequest(BaseModel):
    task_run_id: str = Field(min_length=1, max_length=64)
    session_id: str = Field(min_length=1, max_length=128)
    task: str = Field(min_length=1, max_length=20_000)


class ChaosTaskRequest(BaseModel):
    ticket_id: UUID
    subject: str = Field(min_length=1, max_length=240)
    description: str = Field(min_length=1, max_length=20_000)
    delay_seconds: int = Field(default=15, ge=5, le=90)
    post_model_delay_seconds: int = Field(default=0, ge=0, le=60)


@app.get('/health')
def health() -> dict[str, str]:
    return {
        'status': 'healthy' if runtime.is_running and process_runtime.is_running else 'starting'
    }


class ProcessRequest(BaseModel):
    task: str | None = Field(default=None, min_length=1, max_length=20_000)
    initial_state: dict[str, Any] | None = None
    session_id: str = Field(min_length=1, max_length=128)
    agent_name: str = 'support-assistant'
    metadata: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, max_length=200)


@app.post('/agent/processes', status_code=202)
def start_agent_process(request: ProcessRequest) -> dict[str, str]:
    try:
        initial_state = request.initial_state
        if initial_state is None:
            if request.task is None:
                raise HTTPException(status_code=422, detail='Provide task or initial_state')
            initial_state = {'task': request.task}
        return process_runtime.submit(
            agent_name=request.agent_name,
            session_id=request.session_id,
            initial_state=initial_state,
            metadata=request.metadata,
            idempotency_key=request.idempotency_key,
        )
    except KeyError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except DuplicateProcessError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception('Could not submit PostgreSQL agent process')
        raise HTTPException(status_code=502, detail='Could not submit agent process') from exc


@app.get('/agent/processes/{process_id}')
def get_agent_process(process_id: UUID) -> dict[str, Any]:
    try:
        return process_runtime.get(process_id)
    except AgentProcessNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Agent process not found') from exc


@app.get('/agent/processes/{process_id}/events')
def get_agent_process_events(process_id: UUID) -> list[dict[str, Any]]:
    try:
        return process_runtime.events(process_id)
    except AgentProcessNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Agent process not found') from exc


@app.post('/agent/run', status_code=202)
def start_agent(request: TurnRequest) -> dict[str, str]:
    try:
        return runtime.start_turn(
            task=request.task,
            session_id=request.session_id,
            task_run_id=request.task_run_id,
        )
    except RuntimeNotStartedError as exc:
        raise HTTPException(status_code=503, detail='Agent workflow runtime is not ready') from exc
    except Exception as exc:
        logger.exception('Could not schedule the Strands turn')
        raise HTTPException(status_code=502, detail='Could not start the agent workflow') from exc


@app.get('/agent/run/{workflow_id}')
def get_agent_status(workflow_id: str) -> dict[str, Any]:
    try:
        return runtime.get_turn(workflow_id)
    except RuntimeNotStartedError as exc:
        raise HTTPException(status_code=503, detail='Agent workflow runtime is not ready') from exc
    except WorkflowNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Workflow not found') from exc
    except Exception as exc:
        logger.exception('Could not read Strands workflow status')
        raise HTTPException(status_code=502, detail='Could not read workflow status') from exc


@app.post('/agent/chaos', status_code=202)
def start_chaos_task(request: ChaosTaskRequest) -> dict[str, str]:
    return runtime.start_chaos_task(
        task={
            'ticket_id': str(request.ticket_id),
            'subject': request.subject,
            'description': request.description,
        },
        delay_seconds=request.delay_seconds,
        post_model_delay_seconds=request.post_model_delay_seconds,
    )


@app.get('/agent/chaos/{workflow_id}')
def get_chaos_task(workflow_id: str) -> dict[str, Any]:
    try:
        return runtime.get_chaos_task(workflow_id)
    except WorkflowNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Chaos workflow not found') from exc
