"""Dapr Workflow adapter for project-owned Strands turns."""

import json
import logging
import os
import uuid
from collections.abc import Callable, Sequence
from typing import Any

import boto3
from botocore.exceptions import ClientError
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowRuntime,
)

logger = logging.getLogger(__name__)

WORKFLOW_NAME = 'dapr_strands_turn'
ACTIVITY_NAME = 'dapr_strands_invoke_turn'


class RuntimeNotStartedError(RuntimeError):
    """Raised when an operation is attempted before the workflow runtime starts."""


class WorkflowNotFoundError(LookupError):
    """Raised when Dapr has no workflow instance for the given ID."""


def _workflow(ctx: DaprWorkflowContext, request: dict[str, Any]):
    """Orchestrate a single turn without side effects in workflow code."""
    return (yield ctx.call_activity(ACTIVITY_NAME, input=request))


class _EndpointS3Session:
    """Apply the configured S3-compatible endpoint to Strands' lazy S3 client."""

    def __init__(self, session: boto3.Session, endpoint: str) -> None:
        self._session = session
        self._endpoint = endpoint

    def client(self, service_name: str, **kwargs: Any) -> Any:
        if service_name == 's3':
            kwargs.setdefault('endpoint_url', self._endpoint)
        return self._session.client(service_name, **kwargs)


def _boto_session() -> boto3.Session:
    return boto3.Session(
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
        region_name=os.getenv('AWS_DEFAULT_REGION', 'us-east-1'),
    )


def _s3() -> tuple[Any, str]:
    endpoint = os.getenv('AGENT_S3_ENDPOINT', 'http://rustfs-svc.communication-agent:9000')
    client = _boto_session().client('s3', endpoint_url=endpoint)
    bucket = os.getenv('AGENT_S3_BUCKET', 'agent-sessions')
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = str(exc.response.get('Error', {}).get('Code', ''))
        if code not in {'404', 'NoSuchBucket', 'NotFound'}:
            raise
        client.create_bucket(Bucket=bucket)
    return client, bucket


def _run_turn(
    _: WorkflowActivityContext,
    request: dict[str, Any],
    hooks_factory: Callable[[], Sequence[Any]],
    tools_factory: Callable[[], Sequence[Any]],
    system_prompt: str,
) -> dict[str, str]:
    """Run one Strands invocation; workflow history carries only S3 object keys."""
    s3, bucket = _s3()
    request_body = s3.get_object(Bucket=bucket, Key=str(request['request_key']))['Body'].read()
    turn = json.loads(request_body)
    api_key = os.getenv('OPENROUTER_API_KEY')
    if not api_key:
        raise RuntimeError('OPENROUTER_API_KEY is not configured')

    from strands import Agent
    from strands.models.openai import OpenAIModel
    from strands.session import SnapshotSessionManager
    from strands.storage.s3_storage import S3Storage
    from strands.tools.executors import SequentialToolExecutor

    endpoint = os.getenv('AGENT_S3_ENDPOINT', 'http://rustfs-svc.communication-agent:9000')
    boto_session = _boto_session()
    hooks = list(hooks_factory())
    tools = list(tools_factory())
    session_manager = SnapshotSessionManager(
        str(turn['session_id']),
        storage=S3Storage(
            bucket,
            prefix='strands-sessions',
            boto_session=_EndpointS3Session(boto_session, endpoint),
        ),
        save_latest_on='message',
    )
    model = OpenAIModel(
        client_args={
            'api_key': api_key,
            'base_url': os.getenv('OPENROUTER_BASE_URL', 'https://openrouter.ai/api/v1'),
        },
        model_id=os.getenv('OPENROUTER_MODEL_ID', 'openai/gpt-4o-mini'),
    )
    agent = Agent(
        model=model,
        system_prompt=system_prompt,
        hooks=hooks,
        tools=tools,
        session_manager=session_manager,
        tool_executor=SequentialToolExecutor(),
    )
    result = agent(str(turn['task']))
    content = result.message.get('content', [])
    reply = ''.join(str(block.get('text', '')) for block in content if isinstance(block, dict))
    tool_calls = [call for hook in hooks for call in getattr(hook, 'tool_calls', [])]
    output = {
        'result': reply,
        'tool_calls': tool_calls,
        'session_id': str(turn['session_id']),
    }
    result_key = str(request['result_key'])
    s3.put_object(
        Bucket=bucket,
        Key=result_key,
        Body=json.dumps(output).encode(),
        ContentType='application/json',
    )
    return {'result_key': result_key}


class DaprStrandsRuntime:
    """Own workflow registration, scheduling, and turn status for Strands."""

    def __init__(
        self,
        *,
        hooks_factory: Callable[[], Sequence[Any]] | None = None,
        tools_factory: Callable[[], Sequence[Any]] | None = None,
        system_prompt: str | None = None,
    ) -> None:
        self._runtime: WorkflowRuntime | None = None
        self._client: DaprWorkflowClient | None = None
        self._hooks_factory = hooks_factory or tuple
        self._tools_factory = tools_factory or tuple
        self._system_prompt = system_prompt or (
            'You are a helpful assistant. Use the available tools when the user asks '
            'you to read or change support tickets.'
        )

    @property
    def is_running(self) -> bool:
        return self._runtime is not None and self._client is not None

    def start(self) -> None:
        runtime = WorkflowRuntime()
        runtime.register_workflow(_workflow, name=WORKFLOW_NAME)
        runtime.register_activity(self._invoke_turn, name=ACTIVITY_NAME)
        runtime.start()
        self._runtime = runtime
        self._client = DaprWorkflowClient()
        logger.info('Dapr Strands workflow runtime started')

    def stop(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None
        if self._runtime is not None:
            self._runtime.shutdown()
            self._runtime = None

    def start_turn(self, *, task: str, session_id: str) -> dict[str, str]:
        client = self._require_client()
        workflow_id = str(uuid.uuid4())
        request_key = f'agent-turns/{workflow_id}/request.json'
        result_key = f'agent-turns/{workflow_id}/result.json'
        s3, bucket = _s3()
        s3.put_object(
            Bucket=bucket,
            Key=request_key,
            Body=json.dumps({'task': task, 'session_id': session_id}).encode(),
            ContentType='application/json',
        )
        client.schedule_new_workflow(
            WORKFLOW_NAME,
            input={'request_key': request_key, 'result_key': result_key},
            instance_id=workflow_id,
        )
        return {'workflowId': workflow_id, 'sessionId': session_id}

    def get_turn(self, workflow_id: str) -> dict[str, Any]:
        client = self._require_client()
        state = client.get_workflow_state(instance_id=workflow_id)
        if state is None:
            raise WorkflowNotFoundError(workflow_id)

        raw_status = str(state.runtime_status).lower().rsplit('.', maxsplit=1)[-1]
        status = 'running' if raw_status in {'running', 'pending', 'scheduled'} else raw_status
        response: dict[str, Any] = {'workflowId': workflow_id, 'status': status}
        if status == 'completed' and state.serialized_output:
            output = state.serialized_output
            output = json.loads(output) if isinstance(output, str) else output
            if isinstance(output, dict) and isinstance(output.get('result_key'), str):
                s3, bucket = _s3()
                body = s3.get_object(Bucket=bucket, Key=output['result_key'])['Body'].read()
                result = json.loads(body)
                response['reply'] = result.get('result', '')
                response['toolCalls'] = result.get('tool_calls', [])
                response['sessionId'] = result.get('session_id', '')
        elif status == 'failed':
            failure = state.failure_details
            logger.error(
                'Dapr Strands workflow failed: %s',
                getattr(failure, 'message', 'The workflow failed'),
                extra={'workflow_id': workflow_id},
            )
            response['error'] = 'The agent workflow failed. Check the agent logs for details.'
        return response

    def _require_client(self) -> DaprWorkflowClient:
        if self._client is None:
            raise RuntimeNotStartedError('Dapr Strands workflow runtime is not started')
        return self._client

    def _invoke_turn(
        self, context: WorkflowActivityContext, request: dict[str, Any]
    ) -> dict[str, str]:
        return _run_turn(
            context,
            request,
            self._hooks_factory,
            self._tools_factory,
            self._system_prompt,
        )
