"""End-to-end Strands/PostgreSQL worker crash tests using Testcontainers."""

import json
import os
import queue
import subprocess
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from api.support_triage_process import (
    SUPPORT_TRIAGE_AGENT,
    initial_support_triage_state,
    support_triage_transition,
)
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from strands_postgres import AgentProcessRuntime, AgentTransition, ProcessStatus
from strands_postgres.models import AgentProcess, Base
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.image import DockerImage

from tests.integration.model_stub import OpenAIStreamingStub, _last_user_prompt, _step_from_prompt

ROOT = Path(__file__).resolve().parents[1]
DOCKER_ENABLED = os.getenv('RUN_DOCKER_TESTS') == '1'


@pytest.fixture(scope='session')
def process_worker_image():
    image_tag = f'communication-agent-process-worker-test:{uuid4().hex[:12]}'
    with DockerImage(
        path=str(ROOT),
        tag=image_tag,
        dockerfile_path='tests/integration/Dockerfile',
    ) as image:
        yield str(image)


def _install_pgque(postgres: PostgresContainer) -> None:
    _install_pgque_sql(postgres, ROOT / 'third_party/pgque-v0.3.0-rc.2/pgque.sql')


def _install_pgque_sql(postgres: PostgresContainer, sql_path: Path) -> None:
    installer = sql_path.read_text()
    subprocess.run(
        [
            'docker',
            'exec',
            '-i',
            postgres.get_wrapped_container().id,
            'psql',
            '--username=test',
            '--dbname=test',
            '--single-transaction',
            '--set=ON_ERROR_STOP=1',
        ],
        input=installer,
        check=True,
        capture_output=True,
        text=True,
    )


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
@pytest.mark.parametrize(
    'scenario',
    ['normal_completion', 'during_model_request', 'after_model_before_commit'],
)
@pytest.mark.parametrize('dispatch_backend', ['poll', 'pgque'])
def test_postgres_strands_worker_completes_or_recovers_after_container_kill(
    process_worker_image: str,
    scenario: str,
    dispatch_backend: str,
) -> None:
    stub = OpenAIStreamingStub()
    stub.start()
    worker: DockerContainer | None = None
    replacement: DockerContainer | None = None

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        if dispatch_backend == 'pgque':
            _install_pgque(postgres)
        database_url = postgres.get_connection_url(driver='psycopg')
        engine = create_engine(database_url, pool_pre_ping=True)
        Base.metadata.create_all(engine)
        runtime = AgentProcessRuntime(
            engine=engine,
            agents={SUPPORT_TRIAGE_AGENT: support_triage_transition},
            poll_interval_seconds=0.1,
            dispatch_backend=dispatch_backend,
        )
        if dispatch_backend == 'pgque':
            runtime._initialize_pgque()
        submitted = runtime.submit(
            agent_name=SUPPORT_TRIAGE_AGENT,
            session_id=f'crash-test-{uuid4()}',
            initial_state=initial_support_triage_state(
                {
                    'ticket_id': 'ticket-crash-test',
                    'subject': 'Sign-in problem',
                    'description': 'The customer cannot sign in.',
                }
            ),
            metadata={
                'fault_step': 1,
                'delay_seconds': 0,
                'post_model_delay_seconds': 30 if scenario == 'after_model_before_commit' else 0,
            },
            idempotency_key=f'crash-test-{uuid4()}',
        )
        process_id = UUID(submitted['processId'])

        def start_worker() -> DockerContainer:
            container_database_url = postgres.get_connection_url(
                host='host.docker.internal',
                driver='psycopg',
            )
            container = DockerContainer(process_worker_image).with_command(
                ['/app/.venv/bin/python', '/app/tests/integration/process_worker.py']
            )
            container.with_env('DATABASE_URL', container_database_url)
            container.with_env('OPENROUTER_API_KEY', 'test-key')
            container.with_env(
                'OPENROUTER_BASE_URL', f'http://host.docker.internal:{stub.port}/api/v1'
            )
            container.with_env('OPENROUTER_MODEL_ID', 'stub/model')
            container.with_env('AGENT_PROCESS_LEASE_SECONDS', '12')
            container.with_env('PROCESS_MANAGER_DISPATCH', dispatch_backend)
            container.with_kwargs(extra_hosts={'host.docker.internal': 'host-gateway'})
            return container.start()

        try:
            if scenario != 'normal_completion':
                stub.block_next_request()
            worker = start_worker()
            _wait_for_log(worker, 'PG_AGENT_WORKER_READY', timeout_seconds=30)
            if scenario == 'normal_completion':
                completed = _wait_for_process(
                    runtime, process_id, ProcessStatus.COMPLETED.value, timeout_seconds=120
                )
            else:
                assert stub.wait_until_request_blocked(timeout=60), (
                    'Worker never reached the model stub'
                )
                running = runtime.get(process_id)
                assert running['status'] == ProcessStatus.RUNNING.value
                assert running['state']['step_number'] == 1

                if scenario == 'after_model_before_commit':
                    stub.release_request()
                    _wait_for_log(worker, 'Support triage model returned', timeout_seconds=30)
                worker.get_wrapped_container().kill(signal='SIGKILL')
                worker.stop()
                worker = None
                if scenario == 'during_model_request':
                    stub.release_request()

                _wait_until_lease_expired(engine, process_id, timeout_seconds=30)
                replacement = start_worker()
                _wait_for_log(replacement, 'PG_AGENT_WORKER_READY', timeout_seconds=30)
                completed = _wait_for_process(
                    runtime, process_id, ProcessStatus.COMPLETED.value, timeout_seconds=120
                )

            events = runtime.events(process_id)
            step_events = [
                event for event in events if event['type'] == 'SupportTriageStepCompleted'
            ]
            lease_recoveries = [
                event for event in events if event['type'] == 'AgentProcessLeaseRecovered'
            ]
            counts_by_step = Counter(
                _step_from_prompt(_last_user_prompt(request)) for request in stub.requests
            )

            expected_first_attempt = 1 if scenario == 'normal_completion' else 2
            assert len(lease_recoveries) == (0 if scenario == 'normal_completion' else 1)
            assert [event['protojson']['data']['stepNumber'] for event in step_events] == [
                1,
                2,
                3,
                4,
            ]
            assert [event['protojson']['data']['handlerAttempt'] for event in step_events] == [
                expected_first_attempt,
                1,
                1,
                1,
            ]
            expected_counts = Counter({1: expected_first_attempt, 2: 1, 3: 1, 4: 1})
            assert counts_by_step == expected_counts
            assert len(stub.requests) == sum(expected_counts.values())
            assert completed['state']['completed_steps'][0]['analysis'] == (
                f'stub-answer-{expected_first_attempt}-step-1'
            )
            assert completed['state']['step_number'] is None
        finally:
            stub.release_request()
            if worker is not None:
                worker.stop()
            if replacement is not None:
                replacement.stop()
            engine.dispose()
            stub.stop()


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
def test_pgque_dispatch_commits_step_events_and_retries_a_failed_step() -> None:
    calls: list[int] = []

    def step(context):
        current_step = int(context.state['step'])
        calls.append(current_step)
        if current_step == 2 and calls.count(2) == 1:
            raise RuntimeError('transient step failure')
        return AgentTransition(
            event_type='PgQueDemoStepCompleted',
            protojson={'stepNumber': current_step},
            state={
                'step': current_step + 1,
                'completed': [*context.state['completed'], current_step],
            },
            complete=current_step == 3,
        )

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        _install_pgque(postgres)
        engine = create_engine(postgres.get_connection_url(driver='psycopg'), pool_pre_ping=True)
        Base.metadata.create_all(engine)
        runtime = AgentProcessRuntime(
            engine=engine,
            agents={'pgque-demo': step},
            poll_interval_seconds=0.05,
            dispatch_backend='pgque',
        )
        runtime.start()
        try:
            submitted = runtime.submit(
                agent_name='pgque-demo',
                session_id=f'pgque-test-{uuid4()}',
                initial_state={'step': 1, 'completed': []},
            )
            process_id = UUID(submitted['processId'])
            process = _wait_for_process(
                runtime, process_id, ProcessStatus.COMPLETED.value, timeout_seconds=30
            )
            events = runtime.events(process_id)
            completed_steps = [
                event['protojson']['data']['stepNumber']
                for event in events
                if event['type'] == 'PgQueDemoStepCompleted'
            ]

            assert process['state']['completed'] == [1, 2, 3]
            assert calls == [1, 2, 2, 3]
            assert completed_steps == [1, 2, 3]
            assert any(event['type'] == 'AgentProcessAttemptFailed' for event in events)
        finally:
            runtime.stop()
            engine.dispose()


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
def test_pgque_keeps_work_pending_until_ticker_returns() -> None:
    def finish(context):
        return AgentTransition('Finished', {'task': context.state['task']}, context.state, True)

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        _install_pgque(postgres)
        engine = create_engine(postgres.get_connection_url(driver='psycopg'), pool_pre_ping=True)
        Base.metadata.create_all(engine)
        runtime = AgentProcessRuntime(
            engine=engine,
            agents={'ticker-test': finish},
            poll_interval_seconds=0.05,
            dispatch_backend='pgque',
        )
        runtime.start()
        tick = runtime._tick_pgque
        runtime._tick_pgque = lambda: None
        try:
            submitted = runtime.submit(
                agent_name='ticker-test',
                session_id=f'pgque-ticker-{uuid4()}',
                initial_state={'task': 'wait for ticker'},
            )
            process_id = UUID(submitted['processId'])
            time.sleep(0.5)
            assert runtime.get(process_id)['status'] == ProcessStatus.PENDING.value

            runtime._tick_pgque = tick
            process = _wait_for_process(
                runtime, process_id, ProcessStatus.COMPLETED.value, timeout_seconds=10
            )
            assert process['state']['task'] == 'wait for ticker'
        finally:
            runtime._tick_pgque = tick
            runtime.stop()
            engine.dispose()


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
def test_pgque_retries_a_failed_step_after_retry_maintenance_returns() -> None:
    calls = 0

    def fail_once(context):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError('retry after PgQue maintenance resumes')
        return AgentTransition('Finished', {'ok': True}, {'ok': True}, True)

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        _install_pgque(postgres)
        engine = create_engine(postgres.get_connection_url(driver='psycopg'), pool_pre_ping=True)
        Base.metadata.create_all(engine)
        runtime = AgentProcessRuntime(
            engine=engine,
            agents={'maintenance-test': fail_once},
            poll_interval_seconds=0.05,
            dispatch_backend='pgque',
        )
        runtime.start()
        maintain = runtime._maintain_pgque
        runtime._maintain_pgque = lambda: None
        try:
            submitted = runtime.submit(
                agent_name='maintenance-test',
                session_id=f'pgque-maintenance-{uuid4()}',
                initial_state={'task': 'retry me'},
            )
            process_id = UUID(submitted['processId'])
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                events = runtime.events(process_id)
                if any(event['type'] == 'AgentProcessAttemptFailed' for event in events):
                    break
                time.sleep(0.05)
            else:
                raise AssertionError('PgQue process did not record its first failed attempt')

            time.sleep(1.5)
            assert runtime.get(process_id)['status'] == ProcessStatus.PENDING.value
            assert calls == 1

            runtime._maintain_pgque = maintain
            process = _wait_for_process(
                runtime, process_id, ProcessStatus.COMPLETED.value, timeout_seconds=15
            )
            assert process['state']['ok'] is True
            assert calls == 2
        finally:
            runtime._maintain_pgque = maintain
            runtime.stop()
            engine.dispose()


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
def test_pgque_republishes_a_multi_message_batch_without_losing_processes() -> None:
    def finish(context):
        return AgentTransition('Finished', {'task': context.state['task']}, context.state, True)

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        _install_pgque(postgres)
        engine = create_engine(postgres.get_connection_url(driver='psycopg'), pool_pre_ping=True)
        Base.metadata.create_all(engine)
        runtime = AgentProcessRuntime(
            engine=engine,
            agents={'batch-test': finish},
            poll_interval_seconds=0.05,
            dispatch_backend='pgque',
        )
        runtime.start()
        try:
            process_ids = [
                UUID(
                    runtime.submit(
                        agent_name='batch-test',
                        session_id=f'pgque-batch-{index}-{uuid4()}',
                        initial_state={'task': f'task-{index}'},
                    )['processId']
                )
                for index in range(8)
            ]

            completed = [
                _wait_for_process(
                    runtime, process_id, ProcessStatus.COMPLETED.value, timeout_seconds=30
                )
                for process_id in process_ids
            ]
            assert {process['state']['task'] for process in completed} == {
                f'task-{index}' for index in range(8)
            }
        finally:
            runtime.stop()
            engine.dispose()


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
def test_pgque_releases_partition_while_long_agent_step_runs() -> None:
    """A slow process must not hold a PgQue slot and block another process."""
    entered: queue.Queue[UUID] = queue.Queue()
    release_handlers = threading.Event()
    active_handlers = 0
    max_active_handlers = 0
    active_lock = threading.Lock()

    def slow_step(context):
        nonlocal active_handlers, max_active_handlers
        with active_lock:
            active_handlers += 1
            max_active_handlers = max(max_active_handlers, active_handlers)
        entered.put(context.process_id)
        try:
            if not release_handlers.wait(timeout=30):
                raise TimeoutError('test did not release the handler gate')
        finally:
            with active_lock:
                active_handlers -= 1
        return AgentTransition(
            event_type='SlowStepCompleted',
            protojson={'completed': True},
            state={**context.state, 'completed': True},
            complete=True,
        )

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        _install_pgque(postgres)
        engine = create_engine(postgres.get_connection_url(driver='psycopg'), pool_pre_ping=True)
        runtime = AgentProcessRuntime(
            engine=engine,
            agents={'slow-agent': slow_step},
            worker_count=2,
            partition_count=1,
            poll_interval_seconds=0.05,
            dispatch_backend='pgque',
        )
        try:
            runtime.start()
            process_ids = [
                UUID(
                    runtime.submit(
                        agent_name='slow-agent',
                        session_id=f'backpressure-{uuid4()}',
                        initial_state={'task': f'slow task {index}'},
                    )['processId']
                )
                for index in range(2)
            ]

            observed = {entered.get(timeout=20), entered.get(timeout=20)}
            assert observed == set(process_ids)
            assert max_active_handlers == 2

            release_handlers.set()
            for process_id in process_ids:
                _wait_for_process(
                    runtime, process_id, ProcessStatus.COMPLETED.value, timeout_seconds=20
                )
        finally:
            release_handlers.set()
            runtime.stop()
            engine.dispose()


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
def test_pgque_03_rc2_upgrades_022_queue_and_preserves_its_pending_event() -> None:
    from pgque import PgqueClient
    from psycopg import connect

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        _install_pgque_sql(postgres, ROOT / 'third_party/pgque-v0.2.2/pgque.sql')
        database_url = postgres.get_connection_url(driver='psycopg').replace(
            'postgresql+psycopg://', 'postgresql://'
        )
        with connect(database_url, autocommit=True) as connection:
            client = PgqueClient(connection)
            connection.execute('select pgque.create_queue(%s)', ('migration-test',))
            client.subscribe('migration-test', 'legacy-consumer')
            client.send('migration-test', {'payload': 'retained'}, type='migration.test')
            client.force_next_tick('migration-test')
            client.ticker('migration-test')

        _install_pgque(postgres)

        with connect(database_url, autocommit=True) as connection:
            version_row = connection.execute('select pgque.version()').fetchone()
            assert version_row is not None
            version = version_row[0]
            client = PgqueClient(connection)
            messages = client.receive('migration-test', 'legacy-consumer')
            connection.execute(
                "select pgque.subscribe_partitioned('migration-test', 'partitioned-consumer', 2)"
            )
            slot_count_row = connection.execute(
                "select count(*) from pgque.partition_slot where co_name = 'partitioned-consumer'"
            ).fetchone()
            assert slot_count_row is not None
            slot_count = slot_count_row[0]

        assert version == '0.3.0-rc.2'
        assert len(messages) == 1
        payload = messages[0].payload
        if isinstance(payload, str):
            payload = json.loads(payload)
        assert payload == {'payload': 'retained'}
        assert slot_count == 2


def _wait_for_log(container: DockerContainer, marker: str, *, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        stdout, stderr = container.get_logs()
        output = (stdout + stderr).decode(errors='replace')
        if marker in output:
            return
        container.reload()
        if container.status == 'exited':
            raise AssertionError(f'Worker exited before log marker {marker}:\n{output}')
        time.sleep(0.1)
    stdout, stderr = container.get_logs()
    raise AssertionError(
        f'Timed out waiting for {marker}:\n{(stdout + stderr).decode(errors="replace")}'
    )


def _wait_until_lease_expired(
    engine,
    process_id: UUID,
    *,
    timeout_seconds: float,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        with Session(engine) as session:
            process = session.get(AgentProcess, process_id)
            assert process is not None
            lease_expires_at = process.lease_expires_at
        if lease_expires_at is not None and lease_expires_at <= datetime.now(timezone.utc):
            return
        time.sleep(0.1)
    raise AssertionError(f'Process lease for {process_id} did not expire')


def _wait_for_process(
    runtime: AgentProcessRuntime,
    process_id: UUID,
    status: str,
    *,
    timeout_seconds: float,
) -> dict:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        process = runtime.get(process_id)
        if process['status'] == status:
            return process
        if process['status'] == ProcessStatus.FAILED.value:
            raise AssertionError(f'Process failed before reaching {status}: {process}')
        time.sleep(0.1)
    raise AssertionError(f'Process {process_id} did not reach status {status}')
