"""HTTP boundary for the Dapr Strands runtime."""

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from service_telemetry import configure_telemetry
from strands_dapr import (
    DaprStrandsRuntime,
    RuntimeNotStartedError,
    WorkflowNotFoundError,
)
from strands_governance import AgentLTLHooks

from .support_ticket_tools import support_ticket_tools

logger = logging.getLogger(__name__)

agent_runtime = DaprStrandsRuntime(
    hooks_factory=lambda: [AgentLTLHooks()],
    tools_factory=support_ticket_tools,
    system_prompt=(
        'You are a customer support assistant. Use the support-ticket tools to submit, '
        'read, amend, and cancel tickets. Read a ticket before changing it, use its current '
        'version for amendments and cancellation, and clearly report tool errors to the user.'
    ),
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    agent_runtime.start()
    configure_telemetry(app, service_name='agent')
    try:
        yield
    finally:
        agent_runtime.stop()


app = FastAPI(title='Communication Strands Agent', lifespan=lifespan)


@app.get('/health')
def health() -> dict[str, str]:
    return {'status': 'healthy' if agent_runtime.is_running else 'starting'}


@app.post('/agent/run', status_code=202)
def start_agent(request: dict[str, Any]) -> dict[str, str]:
    try:
        return agent_runtime.start_turn(
            task=str(request.get('task', '')),
            session_id=str(request.get('session_id', '')),
        )
    except RuntimeNotStartedError as exc:
        raise HTTPException(status_code=503, detail='Agent workflow runtime is not ready') from exc
    except Exception as exc:
        logger.exception('Could not schedule the Strands turn')
        raise HTTPException(status_code=502, detail='Could not start the agent workflow') from exc


@app.get('/agent/run/{workflow_id}')
def get_agent_status(workflow_id: str) -> dict[str, Any]:
    try:
        return agent_runtime.get_turn(workflow_id)
    except RuntimeNotStartedError as exc:
        raise HTTPException(status_code=503, detail='Agent workflow runtime is not ready') from exc
    except WorkflowNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Workflow not found') from exc
    except Exception as exc:
        logger.exception('Could not read Strands workflow status')
        raise HTTPException(status_code=502, detail='Could not read workflow status') from exc
