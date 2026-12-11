"""A small PostgreSQL-backed process manager for named Strands agent handlers.

Each handler invocation performs one process step. Its returned event and the new
stream state are committed atomically. A worker crash before that commit can cause
the handler (and any external calls it made) to run again; handlers must therefore
use idempotency keys for side effects.
"""

import json
import logging
import threading
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from typing import Any

from sqlalchemy import Engine, and_, desc, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from .models import AgentProcess, AgentProcessEvent, Base, ProcessStatus

logger = logging.getLogger(__name__)

AgentHandler = Callable[['AgentProcessContext'], 'AgentTransition']


@dataclass(frozen=True)
class AgentProcessContext:
    process_id: uuid.UUID
    agent_name: str
    session_id: str
    state: dict[str, Any]
    metadata: dict[str, Any]
    attempt: int


@dataclass(frozen=True)
class AgentTransition:
    """One state-machine transition produced by an agent handler."""

    event_type: str
    protojson: dict[str, Any]
    state: dict[str, Any]
    complete: bool = False


class AgentProcessNotFoundError(LookupError):
    """Raised when the requested process stream does not exist."""


class DuplicateProcessError(RuntimeError):
    """Raised when an idempotency key already belongs to a different process."""


class AgentProcessRuntime:
    """Persist, schedule, recover, and inspect process streams for agent handlers."""

    def __init__(
        self,
        *,
        engine: Engine,
        agents: Mapping[str, AgentHandler],
        worker_count: int = 1,
        poll_interval_seconds: float = 0.5,
        lease_seconds: int = 60,
        max_attempts: int = 5,
    ) -> None:
        if worker_count < 1:
            raise ValueError('worker_count must be at least 1')
        self._sessions = sessionmaker(bind=engine, expire_on_commit=False)
        self._agents = dict(agents)
        self._worker_count = worker_count
        self._poll_interval = poll_interval_seconds
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    @property
    def is_running(self) -> bool:
        return bool(self._threads)

    def start(self) -> None:
        Base.metadata.create_all(self._sessions.kw['bind'])
        self._stop.clear()
        self._threads = [
            threading.Thread(target=self._worker, name=f'agent-process-worker-{i}', daemon=True)
            for i in range(self._worker_count)
        ]
        for thread in self._threads:
            thread.start()
        logger.info(
            'PostgreSQL agent process runtime started', extra={'workers': len(self._threads)}
        )

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=5)
        self._threads.clear()

    def submit(
        self,
        *,
        agent_name: str,
        session_id: str,
        initial_state: dict[str, Any],
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, str]:
        if agent_name not in self._agents:
            raise KeyError(f'Unknown agent: {agent_name}')
        event_metadata = metadata or {}
        request_hash = sha256(
            json.dumps(
                {
                    'agent_name': agent_name,
                    'session_id': session_id,
                    'initial_state': initial_state,
                    'metadata': event_metadata,
                },
                sort_keys=True,
                separators=(',', ':'),
            ).encode()
        ).hexdigest()
        if idempotency_key:
            with self._sessions() as session:
                existing = session.scalar(
                    select(AgentProcess).where(AgentProcess.idempotency_key == idempotency_key)
                )
                if existing is not None:
                    if existing.request_hash != request_hash:
                        raise DuplicateProcessError(
                            'Idempotency key was already used for a different process request'
                        )
                    return {'processId': str(existing.id), 'status': existing.status}
        process_id = uuid.uuid4()
        process = AgentProcess(
            id=process_id,
            agent_name=agent_name,
            session_id=session_id,
            status=ProcessStatus.PENDING.value,
            version=0,
            current_state=initial_state,
            metadata_json=event_metadata,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            available_at=datetime.now(timezone.utc),
        )
        try:
            with self._sessions.begin() as session:
                session.add(process)
                self._append_event(
                    session,
                    process,
                    'AgentProcessSubmitted',
                    {'initialState': initial_state},
                )
        except IntegrityError as exc:
            if not idempotency_key:
                raise
            with self._sessions() as session:
                existing = session.scalar(
                    select(AgentProcess).where(AgentProcess.idempotency_key == idempotency_key)
                )
                if existing is None:
                    raise exc
                if existing.request_hash != request_hash:
                    raise DuplicateProcessError(
                        'Idempotency key was already used for a different process request'
                    ) from exc
                return {'processId': str(existing.id), 'status': existing.status}
        return {'processId': str(process_id), 'status': ProcessStatus.PENDING.value}

    def get(self, process_id: uuid.UUID) -> dict[str, Any]:
        with self._sessions() as session:
            process = session.get(AgentProcess, process_id)
            if process is None:
                raise AgentProcessNotFoundError(str(process_id))
            return self._serialize(process)

    def events(self, process_id: uuid.UUID) -> list[dict[str, Any]]:
        with self._sessions() as session:
            process = session.get(AgentProcess, process_id)
            if process is None:
                raise AgentProcessNotFoundError(str(process_id))
            return [
                {
                    'sequence': event.sequence,
                    'type': event.event_type,
                    'schemaVersion': event.schema_version,
                    'protojson': event.protojson,
                    'recordedAt': event.recorded_at.isoformat() if event.recorded_at else None,
                }
                for event in process.events
            ]

    def rebuild_projection(self, process_id: uuid.UUID) -> dict[str, Any]:
        """Rebuild a stream row from its latest committed event snapshot."""
        with self._sessions.begin() as session:
            process = session.get(AgentProcess, process_id, with_for_update=True)
            if process is None:
                raise AgentProcessNotFoundError(str(process_id))
            latest = session.scalar(
                select(AgentProcessEvent)
                .where(AgentProcessEvent.process_id == process_id)
                .order_by(desc(AgentProcessEvent.sequence))
                .limit(1)
            )
            if latest is None or not isinstance(latest.protojson, dict):
                raise ValueError(f'Process {process_id} has no reconstructable event snapshot')
            snapshot = latest.protojson
            process.agent_name = str(snapshot['agentName'])
            process.session_id = str(snapshot['sessionId'])
            snapshot_status = str(snapshot['status'])
            process.status = (
                ProcessStatus.PENDING.value
                if snapshot_status == ProcessStatus.RUNNING.value
                else snapshot_status
            )
            process.version = int(snapshot['version'])
            process.current_state = dict(snapshot['state'])
            process.metadata_json = dict(snapshot['metadata'])
            process.attempt = int(snapshot['attempt'])
            process.idempotency_key = snapshot.get('idempotencyKey')
            process.request_hash = str(snapshot['requestHash'])
            process.available_at = (
                datetime.now(timezone.utc)
                if snapshot_status == ProcessStatus.RUNNING.value
                else datetime.fromisoformat(snapshot['availableAt'])
            )
            process.lease_token = None
            process.lease_expires_at = None
            process.last_error = snapshot.get('lastError')
            session.flush()
            return self._serialize(process)

    @staticmethod
    def _serialize(process: AgentProcess) -> dict[str, Any]:
        return {
            'processId': str(process.id),
            'agentName': process.agent_name,
            'sessionId': process.session_id,
            'status': process.status,
            'version': process.version,
            'state': process.current_state,
            'metadata': process.metadata_json,
            'attempt': process.attempt,
            'lastError': process.last_error,
            'createdAt': process.created_at.isoformat() if process.created_at else None,
            'updatedAt': process.updated_at.isoformat() if process.updated_at else None,
        }

    def _worker(self) -> None:
        while not self._stop.is_set():
            try:
                claimed = self._claim()
                if claimed is None:
                    self._stop.wait(self._poll_interval)
                    continue
                process_id, lease_token, context = claimed
                self._execute(process_id, lease_token, context)
            except Exception:
                logger.exception('Agent process worker iteration failed')
                self._stop.wait(self._poll_interval)

    def _claim(
        self,
    ) -> tuple[uuid.UUID, uuid.UUID, AgentProcessContext] | None:
        now = datetime.now(timezone.utc)
        with self._sessions.begin() as session:
            query = (
                select(AgentProcess)
                .where(
                    or_(
                        and_(
                            AgentProcess.status == ProcessStatus.PENDING.value,
                            AgentProcess.available_at <= now,
                        ),
                        and_(
                            AgentProcess.status == ProcessStatus.RUNNING.value,
                            AgentProcess.lease_expires_at < now,
                        ),
                    )
                )
                .order_by(AgentProcess.available_at, AgentProcess.created_at)
                .with_for_update(skip_locked=True)
                .limit(1)
            )
            process = session.scalar(query)
            if process is None:
                return None
            if process.agent_name not in self._agents:
                process.status = ProcessStatus.FAILED.value
                process.last_error = f'No handler registered for agent {process.agent_name}'
                self._append_event(
                    session,
                    process,
                    'AgentProcessFailed',
                    {'error': process.last_error},
                )
                return None
            if process.attempt >= self._max_attempts:
                process.status = ProcessStatus.FAILED.value
                process.last_error = 'Maximum process attempts exceeded after worker lease expiry'
                process.lease_token = None
                process.lease_expires_at = None
                self._append_event(
                    session,
                    process,
                    'AgentProcessFailed',
                    {'error': process.last_error, 'attempt': process.attempt},
                )
                return None
            recovered = process.status == ProcessStatus.RUNNING.value
            process.status = ProcessStatus.RUNNING.value
            process.attempt += 1
            token = uuid.uuid4()
            lease_expires_at = now + timedelta(seconds=self._lease_seconds)
            process.lease_token = token
            process.lease_expires_at = lease_expires_at
            self._append_event(
                session,
                process,
                'AgentProcessLeaseRecovered' if recovered else 'AgentProcessAttemptStarted',
                {
                    'attempt': process.attempt,
                    'leaseExpiresAt': lease_expires_at.isoformat(),
                },
            )
            context = AgentProcessContext(
                process_id=process.id,
                agent_name=process.agent_name,
                session_id=process.session_id,
                state=dict(process.current_state),
                metadata=dict(process.metadata_json),
                attempt=process.attempt,
            )
            return process.id, token, context

    def _execute(
        self,
        process_id: uuid.UUID,
        lease_token: uuid.UUID,
        context: AgentProcessContext,
    ) -> None:
        heartbeat_stop = threading.Event()
        heartbeat = threading.Thread(
            target=self._heartbeat,
            args=(process_id, lease_token, heartbeat_stop),
            name=f'agent-process-heartbeat-{process_id}',
            daemon=True,
        )
        heartbeat.start()
        try:
            transition = self._agents[context.agent_name](context)
            if not transition.event_type or not isinstance(transition.protojson, dict):
                raise ValueError('Agent transitions require an event type and protojson object')
            with self._sessions.begin() as session:
                process = session.get(AgentProcess, process_id, with_for_update=True)
                if process is None or process.lease_token != lease_token:
                    return
                process.current_state = transition.state
                process.status = (
                    ProcessStatus.COMPLETED.value
                    if transition.complete
                    else ProcessStatus.PENDING.value
                )
                handler_attempt = process.attempt
                if not transition.complete:
                    process.attempt = 0
                process.available_at = datetime.now(timezone.utc)
                process.lease_token = None
                process.lease_expires_at = None
                process.last_error = None
                self._append_event(
                    session,
                    process,
                    transition.event_type,
                    {**transition.protojson, 'handlerAttempt': handler_attempt},
                )
        except Exception as exc:
            self._record_failure(process_id, lease_token, exc)
        finally:
            heartbeat_stop.set()
            heartbeat.join(timeout=2)

    def _heartbeat(
        self, process_id: uuid.UUID, lease_token: uuid.UUID, stop: threading.Event
    ) -> None:
        interval = max(1, self._lease_seconds // 3)
        while not stop.wait(interval):
            with self._sessions.begin() as session:
                process = session.get(AgentProcess, process_id, with_for_update=True)
                if process is None or process.lease_token != lease_token:
                    return
                process.lease_expires_at = datetime.now(timezone.utc) + timedelta(
                    seconds=self._lease_seconds
                )

    def _record_failure(
        self, process_id: uuid.UUID, lease_token: uuid.UUID, error: Exception
    ) -> None:
        message = f'{type(error).__name__}: {error}'[:4000]
        with self._sessions.begin() as session:
            process = session.get(AgentProcess, process_id, with_for_update=True)
            if process is None or process.lease_token != lease_token:
                return
            failed = process.attempt >= self._max_attempts
            process.status = ProcessStatus.FAILED.value if failed else ProcessStatus.PENDING.value
            process.last_error = message
            process.lease_token = None
            process.lease_expires_at = None
            delay = min(2 ** max(process.attempt - 1, 0), 60)
            process.available_at = datetime.now(timezone.utc) + timedelta(
                seconds=0 if failed else delay
            )
            self._append_event(
                session,
                process,
                'AgentProcessFailed' if failed else 'AgentProcessAttemptFailed',
                {
                    'attempt': process.attempt,
                    'error': message,
                    'retryInSeconds': 0 if failed else delay,
                },
            )

    def _append_event(
        self,
        session: Session,
        process: AgentProcess,
        event_type: str,
        protojson: dict[str, Any],
    ) -> None:
        process.version += 1
        session.add(
            AgentProcessEvent(
                process_id=process.id,
                sequence=process.version,
                event_type=event_type,
                schema_version=1,
                # Store a full process snapshot alongside event-specific data. The
                # latest event is enough to rebuild the stream head after a damaged
                # projection; earlier events remain the audit/replay history.
                protojson={
                    'processId': str(process.id),
                    'agentName': process.agent_name,
                    'sessionId': process.session_id,
                    'status': process.status,
                    'version': process.version,
                    'attempt': process.attempt,
                    'state': process.current_state,
                    'metadata': process.metadata_json,
                    'idempotencyKey': process.idempotency_key,
                    'requestHash': process.request_hash,
                    'availableAt': process.available_at.isoformat(),
                    'lastError': process.last_error,
                    'data': protojson,
                },
            )
        )
