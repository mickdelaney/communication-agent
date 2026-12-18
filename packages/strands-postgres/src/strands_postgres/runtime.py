"""A small PostgreSQL-backed process manager for named Strands agent handlers.

Each handler invocation performs one process step. Its returned event and the new
stream state are committed atomically. A worker crash before that commit can cause
the handler (and any external calls it made) to run again; handlers must therefore
use idempotency keys for side effects.
"""

import json
import logging
import math
import threading
import uuid
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any, Protocol, cast

from psycopg import Connection
from sqlalchemy import Engine, and_, or_, select
from sqlalchemy.orm import Session

from .contracts import AgentHandler, AgentProcessContext
from .models import AgentProcess, ProcessStatus
from .store import AgentProcessStore

logger = logging.getLogger(__name__)

class _QueueMessage(Protocol):
    payload: Any
    msg_id: Any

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
        dispatch_backend: str = 'poll',
        partition_count: int = 16,
    ) -> None:
        if worker_count < 1:
            raise ValueError('worker_count must be at least 1')
        if dispatch_backend not in {'poll', 'pgque'}:
            raise ValueError("dispatch_backend must be 'poll' or 'pgque'")
        if not 1 <= partition_count <= 256:
            raise ValueError('partition_count must be between 1 and 256')
        self._store = AgentProcessStore(engine)
        self._sessions = self._store.sessions
        self._agents = dict(agents)
        self._worker_count = worker_count
        self._poll_interval = poll_interval_seconds
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._dispatch_backend = dispatch_backend
        self._partition_count = partition_count
        self._queue_name = 'agent_process_work'
        self._consumer_name = 'agent_process_partitioned_v03'
        self._instance_id = uuid.uuid4().hex
        self._last_retry_maintenance = 0.0
        self._last_rotation_maintenance = 0.0
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    @property
    def is_running(self) -> bool:
        return bool(self._threads)

    def start(self) -> None:
        self._store.initialize()
        if self._dispatch_backend == 'pgque':
            self._require_pgque()
            self._initialize_pgque()
        self._stop.clear()
        self._threads = [
            threading.Thread(
                target=self._worker,
                args=(i,),
                name=f'agent-process-worker-{i}',
                daemon=True,
            )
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
        on_created = self._send_ready if self._dispatch_backend == 'pgque' else None
        return self._store.create(
            agent_name=agent_name,
            session_id=session_id,
            initial_state=initial_state,
            metadata=metadata,
            idempotency_key=idempotency_key,
            on_created=on_created,
        )

    def get(self, process_id: uuid.UUID) -> dict[str, Any]:
        return self._store.get(process_id)

    def events(self, process_id: uuid.UUID) -> list[dict[str, Any]]:
        return self._store.events(process_id)

    def rebuild_projection(self, process_id: uuid.UUID) -> dict[str, Any]:
        """Rebuild the stream head from its latest event snapshot."""
        def enqueue_if_pending(session: Session, process: AgentProcess) -> None:
            if self._dispatch_backend == 'pgque' and process.status == ProcessStatus.PENDING.value:
                self._send_ready(session, process.id)

        callback = enqueue_if_pending if self._dispatch_backend == 'pgque' else None
        return self._store.rebuild_projection(process_id, on_rebuilt=callback)

    def _worker(self, worker_index: int) -> None:
        worker_id = f'{self._instance_id}-{worker_index}'
        first_slot = worker_index % self._partition_count
        while not self._stop.is_set():
            try:
                if self._dispatch_backend == 'pgque':
                    self._tick_pgque()
                    self._maintain_pgque()
                    self._schedule_expired_leases()
                    claimed = self._claim_from_pgque(worker_id, first_slot)
                    first_slot = (first_slot + 1) % self._partition_count
                else:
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

    def _initialize_pgque(self) -> None:
        """Create PgQue's partitioned consumer and republish outstanding work."""
        with self._sessions.begin() as session:
            connection = cast(Connection, session.connection().connection.driver_connection)
            connection.execute('select pgque.create_queue(%s)', (self._queue_name,))
            connection.execute(
                "select pgque.set_queue_config(%s, 'ticker_max_count', '1')",
                (self._queue_name,),
            )
            connection.execute(
                'select pgque.subscribe_partitioned(%s, %s, %s)',
                (self._queue_name, self._consumer_name, self._partition_count),
            )
            # A fresh partitioned cursor starts at the current tick. Recreate
            # wakeups from the process table so a queue upgrade cannot strand
            # processes that were pending on the old consumer cursor.
            pending = session.scalars(
                select(AgentProcess).where(AgentProcess.status == ProcessStatus.PENDING.value)
            )
            for process in pending:
                self._send_ready(session, process.id)

    def _tick_pgque(self) -> None:
        """Drive PgQue's required ticker from the worker for this local experiment."""
        from pgque import PgqueClient

        with self._sessions.begin() as session:
            connection = cast(Connection, session.connection().connection.driver_connection)
            PgqueClient(connection).ticker(self._queue_name)

    def _maintain_pgque(self) -> None:
        """Run PgQue retry and rotation maintenance without pg_cron."""
        now = monotonic()
        if now - self._last_retry_maintenance >= 1:
            with self._sessions.begin() as session:
                session.connection().exec_driver_sql('select pgque.maint_retry_events()')
            self._last_retry_maintenance = now
        if now - self._last_rotation_maintenance >= 10:
            with self._sessions.begin() as session:
                session.connection().exec_driver_sql('select pgque.maint()')
            # PgQue requires rotation step 2 to run in its own transaction.
            with self._sessions.begin() as session:
                session.connection().exec_driver_sql('select pgque.maint_rotate_tables_step2()')
            self._last_rotation_maintenance = now

    def _schedule_expired_leases(self) -> None:
        """Publish a deduplicated wakeup when a claimed worker's lease expires."""
        now = datetime.now(timezone.utc)
        with self._sessions.begin() as session:
            processes = session.scalars(
                select(AgentProcess)
                .where(
                    AgentProcess.status == ProcessStatus.RUNNING.value,
                    AgentProcess.lease_expires_at < now,
                    AgentProcess.recovery_wakeup_pending.is_(False),
                )
                .with_for_update(skip_locked=True)
            )
            connection = cast(Connection, session.connection().connection.driver_connection)
            for process in processes:
                lease_token = process.lease_token
                lease_expires_at = process.lease_expires_at
                if lease_token is None or lease_expires_at is None:
                    continue
                connection.execute(
                    'select pgque.send(%s, %s, %s::jsonb, %s)',
                    (
                        self._queue_name,
                        'agent.process.ready',
                        json.dumps({'processId': str(process.id)}),
                        str(process.id),
                    ),
                )
                # Record the outstanding wakeup so the lease scan does not
                # flood PgQue while a message waits for its next tick.
                process.recovery_wakeup_pending = True
                self._append_event(
                    session,
                    process,
                    'AgentProcessRecoveryWakeupScheduled',
                    {'leaseExpiresAt': lease_expires_at.isoformat()},
                )

    def _claim_from_pgque(
        self, worker_id: str, first_slot: int
    ) -> tuple[uuid.UUID, uuid.UUID, AgentProcessContext] | None:
        """Claim one process from a leased PgQue partition and ack its wakeup.

        The slot lease is held only while dispatch is committed. It is released
        before the Strands handler runs, so a slow LLM call cannot block other
        process IDs that hash to the same slot. The process row lease serializes
        steps for one process; PgQue messages are wakeups, not workflow history.
        """
        from pgque import PgqueClient

        now = datetime.now(timezone.utc)
        for slot_offset in range(self._partition_count):
            slot = (first_slot + slot_offset) % self._partition_count
            claimed: tuple[uuid.UUID, uuid.UUID, AgentProcessContext] | None = None
            with self._sessions.begin() as session:
                connection = cast(Connection, session.connection().connection.driver_connection)
                lease_result = connection.execute(
                    'select pgque.claim_slot(%s, %s, %s, %s, %s::interval)',
                    (
                        self._queue_name,
                        self._consumer_name,
                        slot,
                        worker_id,
                        f'{max(30, self._lease_seconds)} seconds',
                    ),
                ).fetchone()
                if lease_result is None:
                    continue
                lease_epoch = lease_result[0]
                if lease_epoch is None:
                    continue

                client = PgqueClient(connection)
                page = client.receive_page_partitioned(
                    self._queue_name,
                    self._consumer_name,
                    slot,
                    self._partition_count,
                    worker_id,
                    page_size=256,
                )
                if page.page_token is None:
                    connection.execute(
                        'select pgque.release_slot(%s, %s, %s, %s)',
                        (self._queue_name, self._consumer_name, slot, worker_id),
                    )
                    continue

                while True:
                    page_token = page.page_token
                    if page_token is None:
                        raise RuntimeError('PgQue returned a page without its checkpoint token')
                    failures: list[dict[str, Any]] = []
                    for message in page.messages:
                        try:
                            process_id = self._message_process_id(message)
                        except TypeError, ValueError:
                            failures.append(
                                {
                                    'msg_id': str(message.msg_id),
                                    'retry_after_seconds': 60,
                                    'reason': 'invalid process id in queue message',
                                }
                            )
                            continue

                        process = session.scalar(
                            select(AgentProcess)
                            .where(AgentProcess.id == process_id)
                            .with_for_update()
                        )
                        if process is None or process.status in {
                            ProcessStatus.COMPLETED.value,
                            ProcessStatus.FAILED.value,
                        }:
                            continue

                        is_expired = (
                            process.status == ProcessStatus.RUNNING.value
                            and process.lease_expires_at is not None
                            and process.lease_expires_at < now
                        )
                        if process.status == ProcessStatus.RUNNING.value and not is_expired:
                            retry_after = (
                                max(
                                    1,
                                    math.ceil((process.lease_expires_at - now).total_seconds()),
                                )
                                if process.lease_expires_at is not None
                                else 1
                            )
                            failures.append(
                                {
                                    'msg_id': str(message.msg_id),
                                    'retry_after_seconds': retry_after,
                                    'reason': 'process lease has not expired',
                                }
                            )
                            continue

                        if (
                            process.status == ProcessStatus.PENDING.value
                            and process.available_at > now
                        ):
                            failures.append(
                                {
                                    'msg_id': str(message.msg_id),
                                    'retry_after_seconds': max(
                                        1, math.ceil((process.available_at - now).total_seconds())
                                    ),
                                    'reason': 'process backoff has not elapsed',
                                }
                            )
                            continue

                        if claimed is None:
                            claimed = self._claim_process(session, process, now)
                        else:
                            # Keep the other ready process wakeups durable, but
                            # do not hold a PgQue page while running an LLM call.
                            self._send_ready(session, process.id)

                    client.ack_page(page_token, worker_id, failures)
                    if page.is_last:
                        break
                    page = client.receive_page_partitioned(
                        self._queue_name,
                        self._consumer_name,
                        slot,
                        self._partition_count,
                        worker_id,
                        page_size=256,
                    )

                connection.execute(
                    'select pgque.release_slot(%s, %s, %s, %s)',
                    (self._queue_name, self._consumer_name, slot, worker_id),
                )
            if claimed is not None:
                return claimed
        return None

    @staticmethod
    def _require_pgque() -> None:
        try:
            import pgque  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                "PgQue dispatch requires the 'pgque' extra: install strands-postgres[pgque]"
            ) from exc

    @staticmethod
    def _message_process_id(message: _QueueMessage) -> uuid.UUID:
        payload = message.payload
        if isinstance(payload, str):
            payload = json.loads(payload)
        if not isinstance(payload, dict) or not isinstance(payload.get('processId'), str):
            raise ValueError(f'Invalid PgQue process message {message.msg_id}')
        return uuid.UUID(payload['processId'])

    def _claim_process(
        self, session: Session, process: AgentProcess, now: datetime
    ) -> tuple[uuid.UUID, uuid.UUID, AgentProcessContext] | None:
        return self._store.claim_process(
            session,
            process,
            now=now,
            registered_agents=set(self._agents),
            lease_seconds=self._lease_seconds,
            max_attempts=self._max_attempts,
        )

    def _send_ready(self, session: Session, process_id: uuid.UUID) -> None:
        connection = cast(Connection, session.connection().connection.driver_connection)
        connection.execute(
            'select pgque.send(%s, %s, %s::jsonb, %s)',
            (
                self._queue_name,
                'agent.process.ready',
                json.dumps({'processId': str(process_id)}),
                str(process_id),
            ),
        )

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
            enqueue = (
                (lambda session, process: self._send_ready(session, process.id))
                if self._dispatch_backend == 'pgque'
                else None
            )
            self._store.commit_transition(
                process_id, lease_token, transition, on_continue=enqueue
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
            if not self._store.renew_lease(process_id, lease_token, self._lease_seconds):
                return

    def _record_failure(
        self, process_id: uuid.UUID, lease_token: uuid.UUID, error: Exception
    ) -> None:
        enqueue = (
            (lambda session, process: self._send_ready(session, process.id))
            if self._dispatch_backend == 'pgque'
            else None
        )
        self._store.record_failure(
            process_id,
            lease_token,
            error,
            max_attempts=self._max_attempts,
            on_retry=enqueue,
        )

    def _append_event(
        self,
        session: Session,
        process: AgentProcess,
        event_type: str,
        protojson: dict[str, Any],
    ) -> None:
        self._store.append_event(session, process, event_type, protojson)
