"""HTTP boundary for the Dapr Strands runtime."""

import logging
import os
from contextlib import asynccontextmanager
from typing import Any, cast
from uuid import UUID

from botocore.exceptions import ClientError
from domain.db import engine
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from service_telemetry import configure_telemetry
from strands_dapr import (
    DaprStrandsRuntime,
    RuntimeNotStartedError,
    WorkflowNotFoundError,
)
from strands_governance import AgentLTLHooks
from strands_postgres import (
    AgentProcessContext,
    AgentProcessNotFoundError,
    AgentProcessRuntime,
    AgentTransition,
    DuplicateProcessError,
)

from .support_ticket_tools import support_ticket_idempotency_scope, support_ticket_tools
from .support_triage_process import SUPPORT_TRIAGE_AGENT, support_triage_transition

logger = logging.getLogger(__name__)
SUPPORT_AGENT_NAME = 'support-assistant'
SUPPORT_SYSTEM_PROMPT = (
    'You are a customer support assistant. Use the support-ticket tools to submit, '
    'read, amend, and cancel tickets. Read a ticket before changing it, use its current '
    'version for amendments and cancellation, and clearly report tool errors to the user.'
)

agent_runtime = DaprStrandsRuntime(
    hooks_factory=lambda: [AgentLTLHooks()],
    tools_factory=support_ticket_tools,
    system_prompt=SUPPORT_SYSTEM_PROMPT,
)


def _support_assistant_transition(context: AgentProcessContext) -> AgentTransition:
    """Run one support-assistant turn and return its durable process transition."""
    api_key = os.getenv('OPENROUTER_API_KEY')
    if not api_key:
        raise RuntimeError('OPENROUTER_API_KEY is not configured')

    import boto3
    from strands import Agent
    from strands.models.openai import OpenAIModel
    from strands.session import SnapshotSessionManager
    from strands.storage.s3_storage import S3Storage

    endpoint = os.getenv('AGENT_S3_ENDPOINT', 'http://rustfs-svc.communication-agent:9000')
    session_id = context.session_id
    bucket = os.getenv('AGENT_S3_BUCKET', 'agent-sessions')
    boto_session = boto3.Session(
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
        region_name=os.getenv('AWS_DEFAULT_REGION', 'us-east-1'),
    )

    class EndpointSession:
        def client(self, service_name: str, **kwargs: Any) -> Any:
            if service_name == 's3':
                kwargs.setdefault('endpoint_url', endpoint)
            return boto_session.client(service_name, **kwargs)

    s3 = boto_session.client('s3', endpoint_url=endpoint)
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = str(exc.response.get('Error', {}).get('Code', ''))
        if code not in {'404', 'NoSuchBucket', 'NotFound'}:
            raise
        s3.create_bucket(Bucket=bucket)

    hooks = cast(list[Any], [AgentLTLHooks()])
    agent = Agent(
        model=OpenAIModel(
            client_args={
                'api_key': api_key,
                'base_url': os.getenv('OPENROUTER_BASE_URL', 'https://openrouter.ai/api/v1'),
            },
            model_id=os.getenv('OPENROUTER_MODEL_ID', 'openai/gpt-4o-mini'),
        ),
        system_prompt=SUPPORT_SYSTEM_PROMPT,
        hooks=hooks,
        tools=support_ticket_tools(),
        session_manager=SnapshotSessionManager(
            session_id,
            storage=S3Storage(
                bucket,
                prefix='strands-sessions',
                boto_session=EndpointSession(),
            ),
            save_latest_on='message',
        ),
    )
    with support_ticket_idempotency_scope(str(context.process_id)):
        result = agent(str(context.state.get('task', '')))
    content = result.message.get('content', [])
    reply = ''.join(str(block.get('text', '')) for block in content if isinstance(block, dict))
    tool_calls = [call for hook in hooks for call in getattr(hook, 'tool_calls', [])]
    output = {'reply': reply, 'toolCalls': tool_calls, 'sessionId': session_id}
    return AgentTransition(
        event_type='StrandsTurnCompleted',
        protojson=output,
        state={**output, 'task': context.state.get('task', '')},
        complete=True,
    )


process_runtime = AgentProcessRuntime(
    engine=engine,
    agents={
        SUPPORT_AGENT_NAME: _support_assistant_transition,
        SUPPORT_TRIAGE_AGENT: support_triage_transition,
    },
)


class ChaosTaskRequest(BaseModel):
    ticket_id: UUID
    subject: str = Field(min_length=1, max_length=240)
    description: str = Field(min_length=1, max_length=20_000)
    delay_seconds: int = Field(default=15, ge=5, le=90)
    post_model_delay_seconds: int = Field(default=0, ge=0, le=60)


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        agent_runtime.start()
        process_runtime.start()
        configure_telemetry(app, service_name='agent')
        yield
    finally:
        process_runtime.stop()
        agent_runtime.stop()


app = FastAPI(title='Communication Strands Agent', lifespan=lifespan)


@app.get('/health')
def health() -> dict[str, str]:
    return {
        'status': 'healthy'
        if agent_runtime.is_running and process_runtime.is_running
        else 'starting'
    }


class ProcessRequest(BaseModel):
    task: str | None = Field(default=None, min_length=1, max_length=20_000)
    initial_state: dict[str, Any] | None = None
    session_id: str = Field(min_length=1, max_length=128)
    agent_name: str = SUPPORT_AGENT_NAME
    metadata: dict[str, Any] = Field(default_factory=dict)


@app.post('/agent/processes', status_code=202)
def start_agent_process(
    request: ProcessRequest,
    idempotency_key: str | None = Header(default=None, alias='Idempotency-Key'),
) -> dict[str, str]:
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
            idempotency_key=idempotency_key,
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


@app.post('/agent/chaos', status_code=202)
def start_chaos_task(request: ChaosTaskRequest) -> dict[str, str]:
    try:
        return agent_runtime.start_chaos_task(
            task={
                'ticket_id': str(request.ticket_id),
                'subject': request.subject,
                'description': request.description,
            },
            delay_seconds=request.delay_seconds,
            post_model_delay_seconds=request.post_model_delay_seconds,
        )
    except RuntimeNotStartedError as exc:
        raise HTTPException(status_code=503, detail='Agent workflow runtime is not ready') from exc
    except Exception as exc:
        logger.exception('Could not schedule the chaos test task')
        raise HTTPException(status_code=502, detail='Could not start chaos test task') from exc


@app.get('/agent/chaos/{workflow_id}')
def get_chaos_task(workflow_id: str) -> dict[str, Any]:
    try:
        return agent_runtime.get_chaos_task(workflow_id)
    except WorkflowNotFoundError as exc:
        raise HTTPException(status_code=404, detail='Chaos workflow not found') from exc
    except Exception as exc:
        logger.exception('Could not read chaos test task status')
        raise HTTPException(status_code=502, detail='Could not read chaos test status') from exc
