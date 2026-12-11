"""Support-ticket triage process definition for the PostgreSQL Strands adapter."""

import logging
import os
import time
from typing import Any

from strands_postgres import AgentProcessContext, AgentTransition

logger = logging.getLogger(__name__)

SUPPORT_TRIAGE_AGENT = 'support-ticket-triage'
SUPPORT_TRIAGE_STEPS = (
    'Classify the customer issue and identify its likely category.',
    'List the important facts and any information still missing.',
    'Recommend the safest useful next action for the support team.',
    'Draft a concise response for a human to review. Do not claim the ticket is resolved.',
)


def support_triage_transition(context: AgentProcessContext) -> AgentTransition:
    """Execute and checkpoint one read-only analysis step for a support ticket."""
    step_number = int(context.state.get('step_number', 1))
    if step_number < 1 or step_number > len(SUPPORT_TRIAGE_STEPS):
        raise ValueError(f'Invalid support triage step: {step_number}')

    api_key = os.getenv('OPENROUTER_API_KEY')
    if not api_key:
        raise RuntimeError('OPENROUTER_API_KEY is not configured')

    from strands import Agent
    from strands.models.openai import OpenAIModel

    delay_seconds = int(context.metadata.get('delay_seconds', 0))
    post_model_delay_seconds = int(context.metadata.get('post_model_delay_seconds', 0))
    fault_step = int(context.metadata.get('fault_step', 1))
    first_fault_attempt = step_number == fault_step and context.attempt == 1
    logger.info(
        'Support triage step started',
        extra={
            'process_id': str(context.process_id),
            'step_number': step_number,
            'attempt': context.attempt,
        },
    )
    if first_fault_attempt and delay_seconds:
        time.sleep(delay_seconds)

    ticket = context.state['ticket']
    completed_steps = list(context.state.get('completed_steps', []))
    prior_analysis = (
        '\n\n'.join(
            f'Step {entry["step_number"]}: {entry["analysis"]}' for entry in completed_steps
        )
        or '(none yet)'
    )
    prompt = (
        f'Ticket ID: {ticket["ticket_id"]}\n'
        f'Subject: {ticket["subject"]}\n'
        f'Description: {ticket["description"]}\n\n'
        f'Prior committed analysis:\n{prior_analysis}\n\n'
        f'Current step: {SUPPORT_TRIAGE_STEPS[step_number - 1]}'
    )
    agent = Agent(
        model=OpenAIModel(
            client_args={
                'api_key': api_key,
                'base_url': os.getenv('OPENROUTER_BASE_URL', 'https://openrouter.ai/api/v1'),
            },
            model_id=os.getenv('OPENROUTER_MODEL_ID', 'openai/gpt-4o-mini'),
        ),
        system_prompt=(
            'You are a read-only customer support triage agent. Analyze only the supplied '
            'ticket. Do not call tools, change ticket data, contact the customer, or claim '
            'that work has been completed.'
        ),
        tools=[],
    )
    result = agent(prompt)
    content = result.message.get('content', [])
    analysis = ''.join(str(block.get('text', '')) for block in content if isinstance(block, dict))
    logger.info(
        'Support triage model returned',
        extra={
            'process_id': str(context.process_id),
            'step_number': step_number,
            'attempt': context.attempt,
        },
    )
    if first_fault_attempt and post_model_delay_seconds:
        time.sleep(post_model_delay_seconds)

    completed_steps.append({'step_number': step_number, 'analysis': analysis})
    complete = step_number == len(SUPPORT_TRIAGE_STEPS)
    next_state = {
        **context.state,
        'completed_steps': completed_steps,
        'step_number': None if complete else step_number + 1,
        'final_analysis': analysis if complete else None,
    }
    return AgentTransition(
        event_type='SupportTriageStepCompleted',
        protojson={'stepNumber': step_number, 'analysis': analysis},
        state=next_state,
        complete=complete,
    )


def initial_support_triage_state(ticket: dict[str, Any]) -> dict[str, Any]:
    """Create the process state for a new support triage run."""
    return {
        'ticket': ticket,
        'step_number': 1,
        'completed_steps': [],
        'final_analysis': None,
    }
