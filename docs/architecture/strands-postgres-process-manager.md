# PostgreSQL process manager for Strands

This is a second execution adapter beside the existing Dapr Workflow adapter. It
keeps the Strands invocation and tool policy, but owns process scheduling and
recovery in PostgreSQL.

## Tables

- `agent_processes` is the stream head: agent name, session ID, status, current
  state, attempt/lease data, optional idempotency key, and caller metadata.
- `agent_process_events` is append-only and keyed by `(process_id, sequence)`.
  Each event has an event type and schema version, plus a `protojson` JSONB
  document containing event data and a snapshot of the stream state after the
  event. That snapshot lets us rebuild the materialized stream head from the
  latest committed event with `AgentProcessRuntime.rebuild_projection()`. A
  rebuild treats a previously running process as pending because its in-memory
  worker lease cannot be restored; its current step may therefore run again.

The current package stores payloads as JSON objects in the ProtoJSON field, but
does not yet generate or validate `.proto` message classes. Event type and
`schema_version` identify the intended payload contract while this prototype
explores the process model.

## Worker and recovery

Workers claim ready rows with `FOR UPDATE SKIP LOCKED`, set a time-limited lease,
and append an attempt event. The registered handler for that `agent_name` runs
outside the transaction and returns one state-machine transition. The worker
then commits the new stream state and transition event atomically. A heartbeat
extends the lease while a handler is active. If a worker disappears, another
worker can reclaim the expired lease. Failures are recorded and retried with
backoff up to the configured attempt limit.

The commit is the checkpoint boundary. If a model or tool call returns and the
worker crashes before committing its transition, that handler call can happen
again. Tool/API side effects must use stable idempotency keys or reconciliation;
the process manager cannot make a remote model or HTTP call exactly-once.
The support-ticket tool adapter scopes mutation keys to the process ID. Ticket
creation receipts make a repeated submission return the original ticket; ticket
amendments use expected-version checks, and cancellation is safe to repeat.

The package accepts a registry of named agent handlers, so multiple Strands
agents can share the same worker pool and tables. Per-process `metadata` can
carry fields such as tenant, ticket, or originating conversation IDs. Keep large
transcripts and model artifacts in object storage; this stream is for process
state and operational/audit events.

## Try the support assistant adapter

With the Kind/Tilt stack running, the normal portal path continues to use Dapr
Workflows. The API also exposes the PostgreSQL adapter for comparison:

```bash
curl -sS http://localhost:8000/chat/process-manager \
  -H 'content-type: application/json' \
  -H 'Idempotency-Key: demo-chat-001' \
  -d '{"sessionId":"demo-session","message":"List the open support tickets"}'
```

The response includes `processId`. Poll
`GET /agent-processes/{processId}` for status/current state and
`GET /agent-processes/{processId}/events` for the event stream. The first
registered handler is `support-assistant`; additional agents are registered by
adding names to the `AgentProcessRuntime` handler mapping.

The `support-assistant` handler runs one full Strands turn per process
transition. A failure before its transition commit repeats that turn. The
`support-ticket-triage` definition is the first stepwise example: each of its
four model calls returns one transition, which the generic runtime commits
before it invokes the next step. Its prompts, step names, and ticket state live
in the API package; the PostgreSQL adapter does not know what a ticket is.

Start a delayed triage process with
`POST /dev/chaos/process-manager/tasks` (enabled when
`ENABLE_CHAOS_TESTS=true`). Set `delaySeconds` to pause before a model call or
`postModelDelaySeconds` to pause after the model returns but before the
transition is committed. For example:

```bash
curl -sS -X POST http://localhost:8000/dev/chaos/process-manager/tasks \
  -H 'content-type: application/json' \
  -H 'Idempotency-Key: triage-demo-001' \
  -d '{"ticketId":"<open-ticket-id>","sessionId":"triage-demo","delaySeconds":10,"postModelDelaySeconds":30}' | jq
```

Poll `GET /agent-processes/{processId}`. When the agent logs
`Support triage model returned`, force-delete the agent pod during the
30-second pause. The PostgreSQL lease expires before another worker reclaims
the process. Poll the event endpoint: step 1 should show
`AgentProcessAttemptStarted` followed by `AgentProcessLeaseRecovered`, but only one committed
`SupportTriageStepCompleted` event for that step; the next committed transition
should be step 2. Earlier completed steps should not be invoked again.
