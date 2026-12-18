"""PostgreSQL persistence for agent process streams and their event history."""

import json
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from typing import Any

from sqlalchemy import Engine, desc, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.schema import SetColumnComment, SetTableComment

from .contracts import AgentProcessContext, AgentTransition
from .models import AgentProcess, AgentProcessEvent, Base, ProcessStatus


class AgentProcessNotFoundError(LookupError):
    """Raised when the requested process stream does not exist."""


class DuplicateProcessError(RuntimeError):
    """Raised when an idempotency key belongs to a different process request."""


class AgentProcessStore:
    """Own process creation, query, event, and projection persistence in PostgreSQL."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.sessions = sessionmaker(bind=engine, expire_on_commit=False)

    def initialize(self) -> None:
        """Create the stream tables and apply the current additive schema fixup."""
        Base.metadata.create_all(self.engine)
        if self.engine.dialect.name == 'postgresql':
            with self.sessions.begin() as session:
                connection = session.connection()
                connection.exec_driver_sql(
                    'alter table agent_processes add column if not exists '
                    'recovery_wakeup_pending boolean not null default false'
                )
                for table in Base.metadata.sorted_tables:
                    if table.comment:
                        connection.execute(SetTableComment(table))
                    for column in table.columns:
                        if column.comment:
                            connection.execute(SetColumnComment(column))

    def create(
        self,
        *,
        agent_name: str,
        session_id: str,
        initial_state: dict[str, Any],
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        on_created: Callable[[Session, uuid.UUID], None] | None = None,
    ) -> dict[str, str]:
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
        existing = self._find_by_idempotency_key(idempotency_key)
        if existing is not None:
            return self._existing_result(existing, request_hash)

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
            with self.sessions.begin() as session:
                session.add(process)
                self.append_event(
                    session, process, 'AgentProcessSubmitted', {'initialState': initial_state}
                )
                if on_created is not None:
                    on_created(session, process_id)
        except IntegrityError as exc:
            if not idempotency_key:
                raise
            existing = self._find_by_idempotency_key(idempotency_key)
            if existing is None:
                raise exc
            return self._existing_result(existing, request_hash)
        return {'processId': str(process_id), 'status': ProcessStatus.PENDING.value}

    def get(self, process_id: uuid.UUID) -> dict[str, Any]:
        with self.sessions() as session:
            process = session.get(AgentProcess, process_id)
            if process is None:
                raise AgentProcessNotFoundError(str(process_id))
            return self.serialize(process)

    def events(self, process_id: uuid.UUID) -> list[dict[str, Any]]:
        with self.sessions() as session:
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

    def rebuild_projection(
        self,
        process_id: uuid.UUID,
        *,
        on_rebuilt: Callable[[Session, AgentProcess], None] | None = None,
    ) -> dict[str, Any]:
        """Rebuild the stream head from its latest committed event snapshot."""
        with self.sessions.begin() as session:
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
            process.recovery_wakeup_pending = False
            process.last_error = snapshot.get('lastError')
            if on_rebuilt is not None:
                on_rebuilt(session, process)
            session.flush()
            return self.serialize(process)

    def claim_process(
        self,
        session: Session,
        process: AgentProcess,
        *,
        now: datetime,
        registered_agents: set[str],
        lease_seconds: int,
        max_attempts: int,
    ) -> tuple[uuid.UUID, uuid.UUID, AgentProcessContext] | None:
        """Record a worker lease and return the handler input in the same transaction."""
        if process.agent_name not in registered_agents:
            process.status = ProcessStatus.FAILED.value
            process.last_error = f'No handler registered for agent {process.agent_name}'
            self.append_event(session, process, 'AgentProcessFailed', {'error': process.last_error})
            return None
        if process.attempt >= max_attempts:
            process.status = ProcessStatus.FAILED.value
            process.last_error = 'Maximum process attempts exceeded after worker lease expiry'
            process.lease_token = None
            process.lease_expires_at = None
            self.append_event(
                session,
                process,
                'AgentProcessFailed',
                {'error': process.last_error, 'attempt': process.attempt},
            )
            return None
        recovered = process.status == ProcessStatus.RUNNING.value
        process.status = ProcessStatus.RUNNING.value
        process.attempt += 1
        process.available_at = now
        process.recovery_wakeup_pending = False
        token = uuid.uuid4()
        lease_expires_at = now + timedelta(seconds=lease_seconds)
        process.lease_token = token
        process.lease_expires_at = lease_expires_at
        self.append_event(
            session,
            process,
            'AgentProcessLeaseRecovered' if recovered else 'AgentProcessAttemptStarted',
            {'attempt': process.attempt, 'leaseExpiresAt': lease_expires_at.isoformat()},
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

    def commit_transition(
        self,
        process_id: uuid.UUID,
        lease_token: uuid.UUID,
        transition: AgentTransition,
        *,
        on_continue: Callable[[Session, AgentProcess], None] | None = None,
    ) -> bool:
        """Atomically save a handler result and its event if the lease is current."""
        if not transition.event_type or not isinstance(transition.protojson, dict):
            raise ValueError('Agent transitions require an event type and protojson object')
        with self.sessions.begin() as session:
            process = session.get(AgentProcess, process_id, with_for_update=True)
            if process is None or process.lease_token != lease_token:
                return False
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
            self.append_event(
                session,
                process,
                transition.event_type,
                {**transition.protojson, 'handlerAttempt': handler_attempt},
            )
            if not transition.complete and on_continue is not None:
                on_continue(session, process)
            return True

    def renew_lease(
        self, process_id: uuid.UUID, lease_token: uuid.UUID, lease_seconds: int
    ) -> bool:
        with self.sessions.begin() as session:
            process = session.get(AgentProcess, process_id, with_for_update=True)
            if process is None or process.lease_token != lease_token:
                return False
            process.lease_expires_at = datetime.now(timezone.utc) + timedelta(
                seconds=lease_seconds
            )
            return True

    def record_failure(
        self,
        process_id: uuid.UUID,
        lease_token: uuid.UUID,
        error: Exception,
        *,
        max_attempts: int,
        on_retry: Callable[[Session, AgentProcess], None] | None = None,
    ) -> None:
        message = f'{type(error).__name__}: {error}'[:4000]
        with self.sessions.begin() as session:
            process = session.get(AgentProcess, process_id, with_for_update=True)
            if process is None or process.lease_token != lease_token:
                return
            failed = process.attempt >= max_attempts
            process.status = ProcessStatus.FAILED.value if failed else ProcessStatus.PENDING.value
            process.last_error = message
            process.lease_token = None
            process.lease_expires_at = None
            delay = min(2 ** max(process.attempt - 1, 0), 60)
            process.available_at = datetime.now(timezone.utc) + timedelta(
                seconds=0 if failed else delay
            )
            self.append_event(
                session,
                process,
                'AgentProcessFailed' if failed else 'AgentProcessAttemptFailed',
                {
                    'attempt': process.attempt,
                    'error': message,
                    'retryInSeconds': 0 if failed else delay,
                },
            )
            if not failed and on_retry is not None:
                on_retry(session, process)

    @staticmethod
    def serialize(process: AgentProcess) -> dict[str, Any]:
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

    @staticmethod
    def append_event(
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
                    'recoveryWakeupPending': process.recovery_wakeup_pending,
                    'data': protojson,
                },
            )
        )

    def _find_by_idempotency_key(self, key: str | None) -> AgentProcess | None:
        if key is None:
            return None
        with self.sessions() as session:
            return session.scalar(
                select(AgentProcess).where(AgentProcess.idempotency_key == key)
            )

    @staticmethod
    def _existing_result(process: AgentProcess, request_hash: str) -> dict[str, str]:
        if process.request_hash != request_hash:
            raise DuplicateProcessError(
                'Idempotency key was already used for a different process request'
            )
        return {'processId': str(process.id), 'status': process.status}
