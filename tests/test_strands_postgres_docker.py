"""End-to-end Strands/PostgreSQL worker crash tests using Testcontainers."""

import os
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
from strands_postgres import AgentProcessRuntime, ProcessStatus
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


@pytest.mark.docker
@pytest.mark.skipif(
    not DOCKER_ENABLED, reason='set RUN_DOCKER_TESTS=1 to run Docker integration tests'
)
@pytest.mark.parametrize(
    'scenario',
    ['normal_completion', 'during_model_request', 'after_model_before_commit'],
)
def test_postgres_strands_worker_completes_or_recovers_after_container_kill(
    process_worker_image: str,
    scenario: str,
) -> None:
    stub = OpenAIStreamingStub()
    stub.start()
    worker: DockerContainer | None = None
    replacement: DockerContainer | None = None

    with PostgresContainer('postgres:19.0-alpine3.25', driver='psycopg') as postgres:
        database_url = postgres.get_connection_url(driver='psycopg')
        engine = create_engine(database_url, pool_pre_ping=True)
        Base.metadata.create_all(engine)
        runtime = AgentProcessRuntime(
            engine=engine,
            agents={SUPPORT_TRIAGE_AGENT: support_triage_transition},
            poll_interval_seconds=0.1,
        )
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
