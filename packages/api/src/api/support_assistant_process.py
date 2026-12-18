"""Strands-backed support-assistant handler for the PostgreSQL process manager."""

import os
from typing import Any, cast

import boto3
from botocore.exceptions import ClientError
from strands_postgres import AgentProcessContext, AgentTransition

from .support_ticket_tools import support_ticket_tools

SYSTEM_PROMPT = (
    'You are a customer support assistant. Use the support-ticket tools to submit, read, '
    'amend, and cancel tickets. Read a ticket before changing it, use its current version '
    'for amendments and cancellation, and clearly report tool errors to the user.'
)


def support_assistant_process_handler(context: AgentProcessContext) -> AgentTransition:
    """Run one complete Strands support turn as a process-manager step.

    This is example-application code: it owns support prompts, MCP tools, model
    configuration, governance hooks, and Strands session storage. The process
    manager only sees the ``AgentProcessContext`` and ``AgentTransition``
    contract, so another application can register a different handler without
    depending on Dapr or this support-ticket example.
    """
    from strands import Agent
    from strands.models.openai import OpenAIModel
    from strands.session import SnapshotSessionManager
    from strands.storage.s3_storage import S3Storage
    from strands.tools.mcp import MCPClient
    from strands_governance import AgentLTLHooks

    api_key = os.getenv('OPENROUTER_API_KEY')
    if not api_key:
        raise RuntimeError('OPENROUTER_API_KEY is not configured')
    endpoint = os.getenv('AGENT_S3_ENDPOINT', 'http://rustfs-svc.communication-agent:9000')
    bucket = os.getenv('AGENT_S3_BUCKET', 'agent-sessions')
    boto_session = boto3.Session(
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
        region_name=os.getenv('AWS_DEFAULT_REGION', 'us-east-1'),
    )
    s3 = boto_session.client('s3', endpoint_url=endpoint)
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = str(exc.response.get('Error', {}).get('Code', ''))
        if code not in {'404', 'NoSuchBucket', 'NotFound'}:
            raise
        s3.create_bucket(Bucket=bucket)

    class EndpointSession:
        def client(self, service_name: str, **kwargs: Any) -> Any:
            if service_name == 's3':
                kwargs.setdefault('endpoint_url', endpoint)
            return boto_session.client(service_name, **kwargs)

    mcp_client = MCPClient(url=os.getenv('API_MCP_URL', 'http://api:8000/mcp/'))
    hooks = cast(list[Any], [AgentLTLHooks()])
    with mcp_client:
        agent = Agent(
            model=OpenAIModel(
                client_args={
                    'api_key': api_key,
                    'base_url': os.getenv('OPENROUTER_BASE_URL', 'https://openrouter.ai/api/v1'),
                },
                model_id=os.getenv('OPENROUTER_MODEL_ID', 'openai/gpt-4o-mini'),
            ),
            system_prompt=SYSTEM_PROMPT,
            hooks=hooks,
            tools=support_ticket_tools(str(context.process_id), mcp_client),
            session_manager=SnapshotSessionManager(
                context.session_id,
                storage=S3Storage(
                    bucket,
                    prefix='strands-sessions-process-manager',
                    boto_session=EndpointSession(),
                ),
                save_latest_on='message',
            ),
        )
        result = agent(str(context.state.get('task', '')))

    content = result.message.get('content', [])
    reply = ''.join(str(block.get('text', '')) for block in content if isinstance(block, dict))
    tool_calls = [call for hook in hooks for call in getattr(hook, 'tool_calls', [])]
    output = {'reply': reply, 'toolCalls': tool_calls, 'sessionId': context.session_id}
    return AgentTransition(
        event_type='StrandsTurnCompleted',
        protojson=output,
        state={**output, 'task': context.state.get('task', '')},
        complete=True,
    )
