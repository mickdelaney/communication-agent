"""Dapr Workflow adapter for project-owned Strands turns."""

import json
import logging
import os
import time
import uuid
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

import boto3
from botocore.exceptions import ClientError
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    RetryPolicy,
    WorkflowActivityContext,
    WorkflowRuntime,
)

logger = logging.getLogger(__name__)

WORKFLOW_NAME = 'dapr_strands_turn'
ACTIVITY_NAME = 'dapr_strands_invoke_turn'
CHAOS_WORKFLOW_NAME = 'dapr_strands_chaos_task'
CHAOS_ACTIVITY_NAME = 'dapr_strands_chaos_step'
CHAOS_MARK_ACTIVITY_NAME = 'dapr_strands_chaos_mark_step'
CHAOS_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(seconds=5),
    max_number_of_attempts=3,
    backoff_coefficient=1.0,
    retry_timeout=timedelta(minutes=5),
)
CHAOS_STEPS = (
    'Summarize the customer issue and identify its likely category.',
    'Analyze what information or investigation would help resolve the issue.',
    'Recommend a safe next action for the support team.',
    'Draft a concise customer response for a human to review. Do not claim the issue is resolved.',
)


class RuntimeNotStartedError(RuntimeError):
    """Raised when an operation is attempted before the workflow runtime starts."""


class WorkflowNotFoundError(LookupError):
    """Raised when Dapr has no workflow instance for the given ID."""


def _workflow(ctx: DaprWorkflowContext, request: dict[str, Any]):
    """Orchestrate a single turn without side effects in workflow code."""
    return (yield ctx.call_activity(ACTIVITY_NAME, input=request))


def _chaos_workflow(ctx: DaprWorkflowContext, request: dict[str, Any]):
    """Run a deliberately slow, read-only, multi-activity ticket analysis."""
    previous_result_key: str | None = None
    result_key = ''
    for index, instruction in enumerate(CHAOS_STEPS, start=1):
        result = yield ctx.call_activity(
            CHAOS_ACTIVITY_NAME,
            input={
                'run_id': request['run_id'],
                'request_key': request['request_key'],
                'step_number': index,
                'instruction': instruction,
                'previous_result_key': previous_result_key,
                'delay_seconds': request['delay_seconds'],
                'post_model_delay_seconds': request['post_model_delay_seconds'],
            },
            retry_policy=CHAOS_RETRY_POLICY,
        )
        result_key = result['result_key']
        yield ctx.call_activity(
            CHAOS_MARK_ACTIVITY_NAME,
            input={
                'run_id': request['run_id'],
                'step_number': index,
                'result_key': result_key,
            },
            retry_policy=CHAOS_RETRY_POLICY,
        )
        previous_result_key = result_key
    return {'result_key': result_key}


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
    tools_factory: Callable[[str, Any], Sequence[Any]],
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
    from strands.tools.mcp import MCPClient

    endpoint = os.getenv('AGENT_S3_ENDPOINT', 'http://rustfs-svc.communication-agent:9000')
    boto_session = _boto_session()
    hooks = list(hooks_factory())
    mcp_client = MCPClient(url=os.getenv('API_MCP_URL', 'http://api:8000/mcp'))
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
    with mcp_client:
        agent = Agent(
            model=model,
            system_prompt=system_prompt,
            hooks=hooks,
            tools=list(tools_factory(str(turn['task_run_id']), mcp_client)),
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
        'task_run_id': str(turn['task_run_id']),
    }
    result_key = str(request['result_key'])
    s3.put_object(
        Bucket=bucket,
        Key=result_key,
        Body=json.dumps(output).encode(),
        ContentType='application/json',
    )
    return {'result_key': result_key}


def _read_json(s3: Any, bucket: str, key: str) -> dict[str, Any]:
    body = s3.get_object(Bucket=bucket, Key=key)['Body'].read()
    return json.loads(body)


def _write_json(s3: Any, bucket: str, key: str, value: dict[str, Any]) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(value).encode(),
        ContentType='application/json',
    )


def _run_chaos_step(
    _: WorkflowActivityContext,
    request: dict[str, Any],
    hooks_factory: Callable[[], Sequence[Any]],
) -> dict[str, str]:
    """Run one slow, side-effect-free Strands step and checkpoint its result in S3."""
    s3, bucket = _s3()
    run_id = str(request['run_id'])
    step_number = int(request['step_number'])
    progress_key = f'chaos-runs/{run_id}/progress.json'
    progress = _read_json(s3, bucket, progress_key)
    attempt = (
        int(progress.get('current_attempt', 0)) + 1
        if progress.get('current_step') == step_number
        else 1
    )
    progress.update(
        {
            'status': 'running',
            'current_step': step_number,
            'current_attempt': attempt,
            'current_phase': 'delaying_before_model',
            'current_instruction': str(request['instruction']),
            'step_started_at': datetime.now(timezone.utc).isoformat(),
        }
    )
    _write_json(s3, bucket, progress_key, progress)

    # Keeps the activity open long enough to kill the worker at a chosen boundary.
    time.sleep(int(request['delay_seconds']))
    progress = _read_json(s3, bucket, progress_key)
    progress['current_phase'] = 'calling_model'
    _write_json(s3, bucket, progress_key, progress)

    ticket = _read_json(s3, bucket, str(request['request_key']))
    previous_result = ''
    previous_result_key = request.get('previous_result_key')
    if previous_result_key:
        previous_result = str(_read_json(s3, bucket, str(previous_result_key)).get('result', ''))

    api_key = os.getenv('OPENROUTER_API_KEY')
    if not api_key:
        raise RuntimeError('OPENROUTER_API_KEY is not configured')

    from strands import Agent
    from strands.models.openai import OpenAIModel

    model = OpenAIModel(
        client_args={
            'api_key': api_key,
            'base_url': os.getenv('OPENROUTER_BASE_URL', 'https://openrouter.ai/api/v1'),
        },
        model_id=os.getenv('OPENROUTER_MODEL_ID', 'openai/gpt-4o-mini'),
    )
    agent = Agent(
        model=model,
        system_prompt=(
            'You are a customer-support triage assistant. Analyze the supplied ticket. '
            'This is a read-only exercise: do not claim to have changed the ticket, '
            'contacted the customer, or resolved the issue.'
        ),
        hooks=list(hooks_factory()),
        tools=[],
    )
    prompt = (
        f'Ticket subject: {ticket["subject"]}\n'
        f'Customer description: {ticket["description"]}\n\n'
        f'Previous analysis:\n{previous_result or "(none yet)"}\n\n'
        f'Current step: {request["instruction"]}'
    )
    result = agent(prompt)
    content = result.message.get('content', [])
    text = ''.join(str(block.get('text', '')) for block in content if isinstance(block, dict))

    progress = _read_json(s3, bucket, progress_key)
    returned_attempts = progress.get('model_returned_attempts', {})
    if not isinstance(returned_attempts, dict):
        returned_attempts = {}
    step_attempts = [int(item) for item in returned_attempts.get(str(step_number), [])]
    step_attempts.append(attempt)
    returned_attempts[str(step_number)] = step_attempts
    progress.update(
        {
            'current_phase': 'model_returned_before_checkpoint',
            'model_returned_attempts': returned_attempts,
            'model_returned_at': datetime.now(timezone.utc).isoformat(),
        }
    )
    _write_json(s3, bucket, progress_key, progress)
    time.sleep(int(request['post_model_delay_seconds']))

    result_key = f'chaos-runs/{run_id}/steps/step-{step_number}.json'
    _write_json(
        s3,
        bucket,
        result_key,
        {
            'step_number': step_number,
            'instruction': request['instruction'],
            'result': text,
            'completed_at': datetime.now(timezone.utc).isoformat(),
        },
    )
    return {'result_key': result_key}


def _mark_chaos_step_completed(
    _: WorkflowActivityContext,
    request: dict[str, Any],
) -> dict[str, bool]:
    """Record completion only after Dapr has observed the step activity result."""
    s3, bucket = _s3()
    run_id = str(request['run_id'])
    step_number = int(request['step_number'])
    progress_key = f'chaos-runs/{run_id}/progress.json'
    progress = _read_json(s3, bucket, progress_key)
    completed_steps = [int(step) for step in progress.get('completed_steps', [])]
    if step_number not in completed_steps:
        completed_steps.append(step_number)
    progress.update(
        {
            'completed_steps': sorted(completed_steps),
            'current_step': None,
            'current_attempt': None,
            'current_phase': None,
            'current_instruction': None,
            'step_completed_at': datetime.now(timezone.utc).isoformat(),
        }
    )
    _write_json(s3, bucket, progress_key, progress)
    return {'marked': True}


class DaprStrandsRuntime:
    """Own workflow registration, scheduling, and turn status for Strands."""

    def __init__(
        self,
        *,
        hooks_factory: Callable[[], Sequence[Any]] | None = None,
        tools_factory: Callable[[str, Any], Sequence[Any]] | None = None,
        system_prompt: str | None = None,
    ) -> None:
        self._runtime: WorkflowRuntime | None = None
        self._client: DaprWorkflowClient | None = None
        self._hooks_factory = hooks_factory or tuple
        self._tools_factory = tools_factory or (lambda _task_run_id, _mcp_client: ())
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
        runtime.register_workflow(_chaos_workflow, name=CHAOS_WORKFLOW_NAME)
        runtime.register_activity(self._invoke_turn, name=ACTIVITY_NAME)
        runtime.register_activity(self._invoke_chaos_step, name=CHAOS_ACTIVITY_NAME)
        runtime.register_activity(_mark_chaos_step_completed, name=CHAOS_MARK_ACTIVITY_NAME)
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

    def start_turn(self, *, task: str, session_id: str, task_run_id: str) -> dict[str, str]:
        client = self._require_client()
        # Keep the workflow and application task-run identities aligned. This
        # makes status and audit records directly correlatable without a map.
        workflow_id = task_run_id
        request_key = f'agent-turns/{workflow_id}/request.json'
        result_key = f'agent-turns/{workflow_id}/result.json'
        s3, bucket = _s3()
        s3.put_object(
            Bucket=bucket,
            Key=request_key,
            Body=json.dumps(
                {'task': task, 'session_id': session_id, 'task_run_id': task_run_id}
            ).encode(),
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
        response: dict[str, Any] = {
            'workflowId': workflow_id,
            'taskRunId': workflow_id,
            'status': status,
        }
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
                response['taskRunId'] = result.get('task_run_id', '')
        elif status == 'failed':
            failure = state.failure_details
            logger.error(
                'Dapr Strands workflow failed: %s',
                getattr(failure, 'message', 'The workflow failed'),
                extra={'workflow_id': workflow_id},
            )
            response['error'] = 'The agent workflow failed. Check the agent logs for details.'
        return response

    def start_chaos_task(
        self,
        *,
        task: dict[str, str],
        delay_seconds: int,
        post_model_delay_seconds: int,
    ) -> dict[str, str]:
        """Schedule a local-only multi-step agent task for recovery experiments."""
        client = self._require_client()
        workflow_id = str(uuid.uuid4())
        request_key = f'chaos-runs/{workflow_id}/ticket.json'
        s3, bucket = _s3()
        _write_json(s3, bucket, request_key, task)
        _write_json(
            s3,
            bucket,
            f'chaos-runs/{workflow_id}/progress.json',
            {
                'run_id': workflow_id,
                'status': 'pending',
                'current_step': None,
                'current_phase': None,
                'completed_steps': [],
                'model_returned_attempts': {},
                'step_count': len(CHAOS_STEPS),
            },
        )
        client.schedule_new_workflow(
            CHAOS_WORKFLOW_NAME,
            input={
                'run_id': workflow_id,
                'request_key': request_key,
                'delay_seconds': delay_seconds,
                'post_model_delay_seconds': post_model_delay_seconds,
            },
            instance_id=workflow_id,
        )
        return {'workflowId': workflow_id, 'status': 'pending'}

    def get_chaos_task(self, workflow_id: str) -> dict[str, Any]:
        """Return Dapr execution state and the last S3 step checkpoint."""
        client = self._require_client()
        state = client.get_workflow_state(instance_id=workflow_id)
        if state is None:
            raise WorkflowNotFoundError(workflow_id)
        raw_status = str(state.runtime_status).lower().rsplit('.', maxsplit=1)[-1]
        status = 'running' if raw_status in {'running', 'pending', 'scheduled'} else raw_status
        s3, bucket = _s3()
        progress: dict[str, Any]
        try:
            progress = _read_json(s3, bucket, f'chaos-runs/{workflow_id}/progress.json')
        except ClientError as exc:
            code = str(exc.response.get('Error', {}).get('Code', ''))
            if code not in {'404', 'NoSuchKey', 'NotFound'}:
                raise
            progress = {'completed_steps': [], 'step_count': len(CHAOS_STEPS)}
        if status == 'completed':
            progress.update({'status': 'completed', 'current_step': None})
        elif status == 'failed':
            progress['status'] = 'failed'
        result: dict[str, Any] = {
            'workflowId': workflow_id,
            'status': status,
            'progress': progress,
        }
        if status == 'completed' and state.serialized_output:
            output = state.serialized_output
            output = json.loads(output) if isinstance(output, str) else output
            if isinstance(output, dict) and isinstance(output.get('result_key'), str):
                result['final_step'] = _read_json(s3, bucket, output['result_key'])
        elif status == 'failed':
            failure = state.failure_details
            result['error'] = getattr(failure, 'message', 'The workflow failed')
        return result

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

    def _invoke_chaos_step(
        self, context: WorkflowActivityContext, request: dict[str, Any]
    ) -> dict[str, str]:
        return _run_chaos_step(context, request, self._hooks_factory)
