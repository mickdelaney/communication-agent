import sys
from pathlib import Path
from threading import Lock
from time import monotonic, sleep
from types import ModuleType, SimpleNamespace
from typing import Generator
from uuid import UUID, uuid4

import pytest
from api.support_triage_process import initial_support_triage_state, support_triage_transition
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session
from strands_postgres import (
    AgentProcessContext,
    AgentProcessRuntime,
    AgentTransition,
    DuplicateProcessError,
    ProcessStatus,
)
from strands_postgres.models import AgentProcess


@pytest.fixture
def engine(tmp_path: Path) -> Generator[Engine, None, None]:
    database = create_engine(
        f'sqlite:///{tmp_path / "test.db"}',
        connect_args={'check_same_thread': False},
    )
    yield database
    database.dispose()


def _wait_for(runtime: AgentProcessRuntime, process_id: str, status: str) -> dict:
    deadline = monotonic() + 10
    while monotonic() < deadline:
        process = runtime.get(UUID(process_id))
        if process['status'] == status:
            return process
        sleep(0.02)
    raise AssertionError(f'Process {process_id} did not reach status {status}')


def test_process_manager_commits_each_transition_and_rebuilds_projection(engine: Engine) -> None:
    def advance(context: AgentProcessContext) -> AgentTransition:
        step = int(context.state['step'])
        completed = [*context.state['completed'], step]
        return AgentTransition(
            event_type='DemoStepCompleted',
            protojson={'stepNumber': step},
            state={'step': step + 1, 'completed': completed},
            complete=step == 3,
        )

    runtime = AgentProcessRuntime(engine=engine, agents={'demo': advance})
    runtime.start()
    try:
        submitted = runtime.submit(
            agent_name='demo',
            session_id='session-1',
            initial_state={'step': 1, 'completed': []},
            metadata={'tenant': 'test'},
        )
        process = _wait_for(runtime, submitted['processId'], ProcessStatus.COMPLETED.value)

        assert process['state']['completed'] == [1, 2, 3]
        assert process['metadata'] == {'tenant': 'test'}
        events = runtime.events(UUID(submitted['processId']))
        completed_events = [event for event in events if event['type'] == 'DemoStepCompleted']
        assert [event['protojson']['data']['stepNumber'] for event in completed_events] == [1, 2, 3]

        with Session(engine) as session:
            stream = session.get(AgentProcess, UUID(submitted['processId']))
            assert stream is not None
            stream.current_state = {'step': 99, 'completed': []}
            stream.version = 99
            session.commit()

        rebuilt = runtime.rebuild_projection(UUID(submitted['processId']))
        assert rebuilt['state']['completed'] == [1, 2, 3]
        assert rebuilt['version'] == len(events)
    finally:
        runtime.stop()


def test_process_submission_is_idempotent(engine: Engine) -> None:
    calls = 0

    def finish(_: AgentProcessContext) -> AgentTransition:
        nonlocal calls
        calls += 1
        return AgentTransition('Finished', {'ok': True}, {'ok': True}, complete=True)

    runtime = AgentProcessRuntime(engine=engine, agents={'demo': finish})
    runtime.start()
    try:
        request = {
            'agent_name': 'demo',
            'session_id': 'session-1',
            'initial_state': {'task': 'hello'},
            'metadata': {'source': 'test'},
            'idempotency_key': 'same-request',
        }
        first = runtime.submit(**request)
        _wait_for(runtime, first['processId'], ProcessStatus.COMPLETED.value)
        second = runtime.submit(**request)

        assert second['processId'] == first['processId']
        assert calls == 1
        with pytest.raises(DuplicateProcessError):
            runtime.submit(
                agent_name='demo',
                session_id='session-1',
                initial_state={'task': 'different'},
                metadata={'source': 'test'},
                idempotency_key='same-request',
            )
    finally:
        runtime.stop()


def test_handler_failure_is_recorded_and_retried(engine: Engine) -> None:
    calls = 0
    lock = Lock()

    def fail_once(_: AgentProcessContext) -> AgentTransition:
        nonlocal calls
        with lock:
            calls += 1
            current_call = calls
        if current_call == 1:
            raise RuntimeError('temporary failure')
        return AgentTransition('Finished', {'ok': True}, {'ok': True}, complete=True)

    runtime = AgentProcessRuntime(engine=engine, agents={'demo': fail_once}, max_attempts=2)
    runtime.start()
    try:
        submitted = runtime.submit(
            agent_name='demo', session_id='session-1', initial_state={'step': 1}
        )
        process = _wait_for(runtime, submitted['processId'], ProcessStatus.COMPLETED.value)
        events = runtime.events(UUID(submitted['processId']))

        assert process['attempt'] == 2
        assert any(event['type'] == 'AgentProcessAttemptFailed' for event in events)
        assert calls == 2
    finally:
        runtime.stop()


def test_support_triage_definition_returns_four_checkpointable_steps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prompts: list[str] = []

    class FakeAgent:
        def __init__(self, **_: object) -> None:
            pass

        def __call__(self, prompt: str) -> SimpleNamespace:
            prompts.append(prompt)
            return SimpleNamespace(message={'content': [{'text': f'analysis-{len(prompts)}'}]})

    class FakeModel:
        def __init__(self, **_: object) -> None:
            pass

    strands = ModuleType('strands')
    setattr(strands, 'Agent', FakeAgent)
    models = ModuleType('strands.models')
    openai = ModuleType('strands.models.openai')
    setattr(openai, 'OpenAIModel', FakeModel)
    monkeypatch.setitem(sys.modules, 'strands', strands)
    monkeypatch.setitem(sys.modules, 'strands.models', models)
    monkeypatch.setitem(sys.modules, 'strands.models.openai', openai)
    monkeypatch.setenv('OPENROUTER_API_KEY', 'test-key')

    state = initial_support_triage_state(
        {'ticket_id': 'ticket-1', 'subject': 'Login issue', 'description': 'Cannot sign in'}
    )
    for expected_step in range(1, 5):
        context = AgentProcessContext(
            process_id=uuid4(),
            agent_name='support-ticket-triage',
            session_id='triage-session',
            state=state,
            metadata={},
            attempt=1,
        )
        transition = support_triage_transition(context)
        assert transition.protojson['stepNumber'] == expected_step
        assert transition.protojson['analysis'] == f'analysis-{expected_step}'
        assert transition.complete is (expected_step == 4)
        state = transition.state

    assert len(prompts) == 4
    assert 'analysis-1' in prompts[1]
    assert state['step_number'] is None
    assert state['final_analysis'] == 'analysis-4'
