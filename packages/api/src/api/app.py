import logging
import os
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import requests
import uvicorn
from domain.db import SessionLocal, initialize_database
from domain.tickets import TicketNotFoundError, get_ticket
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from service_telemetry import configure_telemetry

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


def invoke_agent(path: str, *, method: str, payload: dict[str, Any] | None = None) -> Any:
    """Call the internal Strands app through Dapr service invocation."""
    try:
        response = requests.request(
            method,
            f'{base_url}/agent/run{path}',
            json=payload,
            headers=agent_headers,
            timeout=30,
        )
        response.raise_for_status()
        return response.json()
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


@app.get('/workflows/{workflow_id}')
def workflow_status(workflow_id: str):
    return invoke_agent(f'/{workflow_id}', method='GET')


def main() -> None:
    # Get port from environment variable or default to 8000
    port = int(os.environ.get('PORT', 8000))
    uvicorn.run(app, host='0.0.0.0', port=port)


if __name__ == '__main__':
    main()
