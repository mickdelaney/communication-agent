"""Strands wrappers that call the support-ticket MCP server."""

import json
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from strands import ToolContext, tool
from strands.tools.mcp import MCPClient


def support_ticket_tools(task_run_id: str, mcp_client: MCPClient) -> list[Any]:
    """Create session-bound wrappers over the remote MCP mutation tools."""

    @tool(context=True)
    def list_support_tickets(tool_context: ToolContext, status: str | None = None) -> Any:
        """List support tickets, optionally filtered by status."""
        return _call(mcp_client, 'list_support_tickets', tool_context, {'status': status})

    @tool(context=True)
    def get_support_ticket(tool_context: ToolContext, ticket_id: str) -> Any:
        """Read a support ticket before proposing a change."""
        return _call(
            mcp_client,
            'get_support_ticket',
            tool_context,
            {'ticket_id': ticket_id},
        )

    @tool(context=True)
    def submit_support_ticket(
        tool_context: ToolContext,
        customer_name: str,
        customer_email: str,
        subject: str,
        description: str,
    ) -> Any:
        """Submit a support ticket through the API-owned mutation contract."""
        return _call(
            mcp_client,
            'submit_support_ticket',
            tool_context,
            {
                'customer_name': customer_name,
                'customer_email': customer_email,
                'subject': subject,
                'description': description,
                'task_run_id': task_run_id,
            },
        )

    @tool(context=True)
    def amend_support_ticket(
        tool_context: ToolContext,
        ticket_id: str,
        expected_version: int,
        subject: str | None = None,
        description: str | None = None,
    ) -> Any:
        """Amend an open ticket; read it first and use its current version."""
        arguments: dict[str, Any] = {
            'ticket_id': ticket_id,
            'expected_version': expected_version,
            'task_run_id': task_run_id,
        }
        if subject is not None:
            arguments['subject'] = subject
        if description is not None:
            arguments['description'] = description
        return _call(mcp_client, 'amend_support_ticket', tool_context, arguments)

    @tool(context=True)
    def cancel_support_ticket(
        tool_context: ToolContext, ticket_id: str, expected_version: int
    ) -> Any:
        """Cancel an open ticket; read it first and use its current version."""
        return _call(
            mcp_client,
            'cancel_support_ticket',
            tool_context,
            {
                'ticket_id': ticket_id,
                'expected_version': expected_version,
                'task_run_id': task_run_id,
            },
        )

    return [
        list_support_tickets,
        get_support_ticket,
        submit_support_ticket,
        amend_support_ticket,
        cancel_support_ticket,
    ]


def _call(
    mcp_client: MCPClient,
    name: str,
    tool_context: ToolContext,
    arguments: dict[str, Any],
) -> Any:
    tool_use_id = str(tool_context.tool_use['toolUseId'])
    if name in {'submit_support_ticket', 'amend_support_ticket', 'cancel_support_ticket'}:
        run_id = str(arguments['task_run_id'])
        arguments['idempotency_key'] = str(uuid5(NAMESPACE_URL, f'{run_id}:{tool_use_id}'))
    result = mcp_client.call_tool_sync(tool_use_id, name, arguments)
    if result.get('status') == 'error':
        return {'error': _result_text(result.get('content', [])), 'status': 'error'}
    if isinstance(result.get('structuredContent'), dict):
        return result['structuredContent']
    return _decode_result(result.get('content', []))


def _decode_result(content: list[Any]) -> Any:
    text = _result_text(content)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def _result_text(content: list[Any]) -> str:
    return '\n'.join(str(block.get('text', '')) for block in content if isinstance(block, dict))
