# PostgreSQL process manager

This package persists long-running agent processes in PostgreSQL. Each process
has a current state row in `agent_processes` and an ordered history of submitted
work, attempts, and completed steps in `agent_process_events`.

The process manager does not define an agent's prompts, tools, model, or domain
rules. The application registers a handler for each `agent_name`. The contract
types are in `strands_postgres.contracts`; they have no Strands or PgQue
dependency. A handler may use Strands (or another implementation), receives an
`AgentProcessContext`, and returns an `AgentTransition` containing the event
and new process state:

```python
def handle_step(context: AgentProcessContext) -> AgentTransition:
    result = run_one_agent_step(context.state)
    next_state = advance_state(context.state, result)
    return AgentTransition(
        event_type='ResearchStepCompleted',
        protojson={'summary': result.summary},
        state=next_state,
        complete=next_state['finished'],
    )
```

## Metadata for tools

The contract dataclasses attach descriptions and stable semantic labels to
their fields through standard `dataclasses.field(metadata=...)`. Tooling can
inspect `dataclasses.fields(AgentProcessContext)` or
`dataclasses.fields(AgentTransition)` without importing Strands.

The SQLAlchemy models provide PostgreSQL table and column comments for database
inspection tools, plus structured details under `Column.info['agentic']` for
Python tooling. `AgentProcessStore.initialize()` applies those comments to
existing PostgreSQL tables as well as new ones. Other databases still expose
the descriptions through SQLAlchemy metadata.

The JSON fields are intentionally marked as agent-specific. Their actual keys
and value types need a schema supplied by each registered agent or event type;
the shared package cannot infer those from the generic process tables.

The handler is called outside the database transaction. When it returns, the
runtime saves the event and new state together. A worker failure before that
commit can cause the same handler step to run again. Model calls may therefore
be repeated, and mutation APIs need their own retry contract. The handler must
not assume that returning once means its result has been committed.

## Current runtime

`AgentProcessStore` owns process creation, idempotency checks, queries, event
appends, claims and leases, handler-result commits, failure recording, and
rebuilding the process row from its latest event snapshot. Handler results,
their event, and the updated stream state are committed together.

`AgentProcessRuntime` owns worker threads, handler invocation, and finding work.
The store is the persistence boundary, but worker coordination and PgQue are
not yet separate modules or packages.

- `dispatch_backend="poll"` asks PostgreSQL for ready processes.
- `dispatch_backend="pgque"` uses PgQue messages containing process IDs. Install
  the optional dependency with `strands-postgres[pgque]` to enable this mode.

When PgQue is enabled, the runtime supplies callbacks so process creation,
projection rebuilding, and the corresponding PgQue message are committed in
the same PostgreSQL transaction. The store itself does not import PgQue.

PgQue messages are delivery hints; PostgreSQL process state and event history
remain authoritative. The worker claims a process, invokes its registered
handler, then commits the returned step. See the [architecture walkthrough](../../docs/architecture/strands-postgres-process-manager.md)
for the current failure and recovery guarantees.

The package has no Dapr dependency. Dapr Workflows remain a separate experiment
in `packages/strands-dapr`; they do not own these PostgreSQL process records.

## Example application handler

The support-ticket example's Strands setup is in
[`support_assistant_process.py`](../api/src/api/support_assistant_process.py).
It owns the support prompt, MCP tools, AgentLTL hook, model configuration, and
RustFS session manager. The handler contract itself is the small seam between
that application code and the PostgreSQL process manager.
