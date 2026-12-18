# PostgreSQL process manager for Strands

See the [editable PgQue and process-event diagram](../diagrams/pgque.excalidraw).

## Context

An agent task can take seconds or minutes because it waits on model and tool
calls. A Kafka/Dapr consumer should accept the event and return quickly; making
it wait for the entire agent run can stop other events on the same Kafka
partition (a group of messages handled in order) from being delivered. Here, a
**process** means one accepted agent task. This experiment records each process
in PostgreSQL, sends it to a local worker, and saves each completed step.

The comparison is with the existing Dapr Workflow adapter. Both can coordinate
asynchronous work, but they persist progress differently:

- Dapr stores workflow history and activity results.
- This adapter stores process state and step events in PostgreSQL.
- PgQue is an optional queue in front of those PostgreSQL
  processes. It does not replace their state or history.

The diagram shows the intended Kafka/Dapr ingress shape. In the local prototype,
`POST /chat/process-manager` acts as ingress; it does not yet consume Kafka.

## Goal and intended outcome

The ingress path should record the accepted event and tell Kafka it was
accepted without waiting for the model. Workers should run different processes
in parallel and keep steps for each process in order. If a worker dies, another
should continue from the last saved step. The step that was running may run
again; exactly-once execution is not the goal. The goal is durable progress and
safe retries for business changes. A mutation API decides whether it needs an
idempotency ID in its call signature and what repeating that ID means.

## Architecture at a glance

```mermaid
flowchart LR
  Source[Event producer] --> Broker[Kafka]
  Broker -->|Dapr Pub/Sub| Ingress[Agent ingress<br/>validate and accept]
  Ingress -->|one PostgreSQL transaction| Process[(agent_processes<br/>current status and state)]
  Ingress -->|same transaction| Events[(agent_process_events<br/>step history)]
  Ingress -->|same transaction: enqueue process ID| Queue[(PgQue optional<br/>queue and backlog)]
  Queue --> Worker[Worker pool]
  Worker --> Handler[Strands handler<br/>model and tool work]
  Handler -->|save completed step| Events[(agent_process_events<br/>step history)]
  Events --> Process
  Handler -->|enqueue process ID for next step| Queue
  Handler -->|external effects| APIs[Business APIs<br/>save changes and recognize repeats]
```

PostgreSQL records each process's current state and its history of saved steps.
PgQue holds small queue messages containing process IDs. A worker reads a
message, looks up that process in PostgreSQL, and attempts its next step. Before
running it, the worker places a temporary, expiring claim on the process row so
another worker will not run the same process at the same time. Each saved event
gets the next sequence number, recording the order in which steps completed.

## What each part owns

| Part | Responsibility | It does not own |
| --- | --- | --- |
| Kafka + Dapr ingress | Deliver the task event; let ingress record it and respond quickly | Long-running Strands execution |
| `agent_processes` | Current status/state, temporary worker claim, attempt/retry details, caller-supplied metadata | Step history or queue messages |
| `agent_process_events` | Ordered record of submitted tasks, attempts, recovery, failures, and completed steps | Queue delivery or worker scheduling |
| PgQue (optional) | Queue messages with process IDs; fixed message groups for ordering, backlog, and delayed retries | Business state, step history, or making API changes safe to repeat |
| Worker pool | Find ready processes, claim them, and invoke the registered handler | Saved progress until a handler step is committed |
| Strands handler | Perform one agent step and return the resulting process state | Scheduling or database writes |
| Business API | Validate and save domain changes; recognize repeated operations where supported | Agent task coordination |

## Process lifecycle

1. **Accept:** ingress checks whether this Kafka event was already handled,
   creates the process and its `AgentProcessSubmitted` event, and adds a queue
   message containing the process ID in one PostgreSQL transaction. It tells
   Kafka the event was accepted only after that transaction commits. If queueing
   cannot share the transaction, use an **outbox**: a database row that a
   separate dispatcher retries until the queue message is sent.
2. **Claim:** a worker places a short-lived claim on a ready process and records
   an attempt. The claim prevents two workers from running the same process at
   once. If the worker disappears, the claim expires so another worker can take
   over.
3. **Run:** the handler runs outside the database transaction. PgQue groups
   queue messages into a fixed number of ordered partitions. PgQue gives a
   worker a temporary slot to process messages from one partition. The worker
   releases that slot before starting long model/tool work, so a slow process
   does not block other processes assigned to the same partition.
4. **Save:** on success, the worker adds a step event to the history and updates
   the current process row in one transaction. If the process is not complete
   or failed, it also adds a queue message for its next step.
5. **Recover:** if a worker disappears, another worker takes over after the
   temporary claim expires. It may run the step that had not yet been saved;
   previously saved steps are not repeated.

Saving a handler step is the checkpoint boundary. The process manager does not
capture a Python stack or resume a Strands call mid-invocation.

## Why keep the process tables and PgQue?

They both refer to the process ID, but do different jobs:

- `agent_processes` is the current process row: agent name, session ID, status,
  current state, attempt and temporary-claim details, optional idempotency key,
  and caller-supplied metadata.
- `agent_process_events` keeps an ordered history keyed by
  `(process_id, sequence)`. New events are added; earlier history is not
  overwritten. Each event has a type, schema version, and `protojson` JSONB
  payload: JSON data shaped like a Protocol Buffers message, plus a copy of the
  process state after the event. The current process row can be rebuilt from
  the latest saved event. A process that was running becomes ready to run again
  because its temporary worker claim cannot be restored.
- PgQue stores queue messages, not process steps. A message contains a process
  ID so the worker can find the authoritative process row. If a message is
  delivered twice, the row's current state and temporary claim prevent the
  process from advancing twice at once. PostgreSQL can queue unfinished
  processes again if needed.

Use `process_id` as the PgQue partition key so messages for one process go to
the same message group. This helps PgQue deliver that process's messages in
order, but correctness comes from PostgreSQL: its temporary claim prevents
concurrent execution, and the event sequence records saved-step order. PgQue
maps many processes onto a fixed number of groups. A worker releases its
temporary PgQue slot before its model call and keeps only its temporary process
claim in PostgreSQL.
See the [PgQue partition-key guide](https://pgque.dev/docs/partition-keys/).

The prototype stores event payloads as JSON objects in the `protojson` field;
it does not yet generate or validate `.proto` message classes. The event type
and `schema_version` identify the expected data shape.

## PgQue queue experiment

With `PROCESS_MANAGER_DISPATCH=pgque`, workers get process IDs from PgQue
instead of repeatedly querying PostgreSQL for ready processes with
`SKIP LOCKED` (a database query that lets workers claim different rows without
waiting for each other). Set `PROCESS_MANAGER_DISPATCH=poll` to use that
database-polling mode; it is the default. Kind/Tilt pins PgQue `0.3.0-rc.2`,
starts four worker threads over sixteen PgQue message groups, and runs PgQue's
retry and table-maintenance tasks in the worker. No `pg_cron` is required.

This is prerelease software: PgQue `0.3.0-rc.2` is a release candidate, while
the stable SQL installer remains 0.2.2. See the
[release notes](https://github.com/NikolayS/PgQue/releases/tag/v0.3.0-rc.2).
The adapter uses the 0.3 partition/page API; the Python client receives and marks
messages handled in limited batches, while sending to a specific message group
and managing its temporary slot use the pinned SQL API directly.
`partition_count` (the number of message groups) is fixed for a consumer;
changing it needs a controlled migration. The checked-in 0.3.0-rc.2 SQL bundle,
release checksum, and licenses are under
[`third_party/pgque-v0.3.0-rc.2`](../../third_party/pgque-v0.3.0-rc.2).

### Slow work and queue delivery

- Ingress returns after it saves the process and adds its PgQue message; it
  does not wait for model/tool work.
- Workers read and mark a limited batch of PgQue messages handled. In the same
  database transaction, they release their temporary PgQue slot before
  invoking Strands.
- Different processes can run at once. A long model call holds the process's
  temporary PostgreSQL claim, not a PgQue slot.
- If a worker crashes after marking a queue message handled, a recovery scan
  finds the expired process claim and adds the unfinished process to the queue.
- A failed handler records when it can be tried again and adds a queue message.
  PgQue delays delivery until that retry time. Expired process claims are
  detected and those processes are queued again.

Kafka and PostgreSQL do not share a transaction, so ingress must recognize a
Kafka message ID it has already accepted. The worker may call the model or an
API more than once if it crashes before saving the step. That is expected
at-least-once execution, not a system failure. For a mutation that needs
deduplication, put an idempotency ID in the API's call signature. The caller
creates one stable ID for that logical operation and reuses it on retry; the
API defines the key's scope, retention, and behavior for the same key with the
same or different request. For example, it can save and return the first
response for a repeat, and reject reuse with different request data. This is
similar to [Stripe's idempotent request contract](https://docs.stripe.com/api/idempotent_requests).
Some operations are naturally safe to repeat and may not need an explicit key.

## Recovery guarantees and limits

| Failure point | Result |
| --- | --- |
| Ingress saves the process and queue message, then crashes before confirming to Kafka | Kafka may deliver the event again; ingress finds and returns the existing process |
| Worker crashes before claiming a process | Another worker can read its queue message and claim it |
| Worker crashes during a handler | The temporary claim expires; the same handler step may run again |
| Handler step is saved, then worker crashes before queueing the next step | The saved step remains; a recovery scan can queue the process again |
| External API action succeeds, but the handler step is not saved | The API action may repeat; the API defines whether a stable idempotency ID returns the original result or whether the caller must check the outcome |
| PostgreSQL is unavailable | Ingress cannot accept work durably and workers cannot advance processes; retry after PostgreSQL recovers |

PostgreSQL state does not remove the need for database backups, availability,
and event/payload retention. Large transcripts and model artifacts belong in
object storage; keep process state and operational history compact.

## Conclusion: sound pattern, not production-proven yet

**The process manager is a sound design for recovering long-running agent tasks
after worker failures, provided each mutation is naturally retry-safe or its
API defines idempotency behavior. PgQue is an optional way to feed work to
workers; it is not what makes process recovery correct.** The PostgreSQL
process state and saved step history are the source
of truth. When the process state, its history record, and the next PgQue message
are saved in one transaction, a crash cannot leave those three records partly
updated.

The limits are important:

- A worker can die after a model or API call finishes but before the step is
  saved. The handler then runs again. The current worker's temporary claim
  prevents an expired worker from saving over a newer worker's state, but it
  cannot undo or stop an external request the old worker already sent.
- Therefore, each mutation API must define how it handles retries. Its call
  signature can accept an idempotency ID; the caller supplies a stable ID and
  reuses it for that logical operation. The API can store the first result,
  return it for matching retries, and reject the same ID with different input.
  This protects the business change, not model-call count or provider charges.
- PostgreSQL is both the process store and, with PgQue enabled, the queue store.
  If PostgreSQL is unavailable, new tasks cannot be accepted and workers cannot
  make progress. PgQue does not add database availability or capacity by itself.
- PgQue `0.3.0-rc.2` is still a release candidate. The current Kind setup and
  crash scenarios demonstrate the intended recovery behavior, but do not prove
  production load, failover, upgrades, or operations at scale.

So: **robust as a prototype architecture for at-least-once execution with
durable step progress and API-defined retry behavior; not yet a
production-robust service.** We do not require each model invocation to run
only once. Before relying on it in production, validate PostgreSQL
backup/failover and recovery, test stale
workers and repeated API calls, measure queue lag and throughput under load,
and move to a supported PgQue release. Keep the polling mode as a simpler
baseline: adopt PgQue when its measured dispatch and backpressure benefits
justify the added queue operations and release risk.

## Current prototype and comparison

The PostgreSQL adapter accepts a list of named handlers, so multiple Strands
agents can share the workers and tables. Per-process `metadata` carries
caller-supplied details such as tenant, ticket, or originating conversation
IDs. The support-ticket tool adapter scopes mutation keys to the process ID: a
repeated ticket creation returns its original receipt, amendments check the
ticket's expected version, and cancellation is safe to repeat.

The `support-assistant` handler runs one full Strands turn before saving a
process step. A crash before that step is saved repeats the turn. The
`support-ticket-triage` definition is a stepwise example: each of its four model
calls returns one step result, which the runtime saves before starting the next
step. Prompts, step names, and ticket state live in the API package;
the PostgreSQL adapter does not know the ticket domain.

The existing Dapr adapter currently runs one full Strands turn as one Dapr
activity, so it can only recover between whole turns. The PostgreSQL process
manager saves the result of each registered handler step in the application's
event tables. Neither is universally better: compare both with crash tests.
Either can repeat work that has not yet been saved. PgQue only manages the
processes waiting for workers; it does not change what happens when a worker
crashes during a step.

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

Start a delayed triage process with
`POST /dev/chaos/process-manager/tasks` (enabled when
`ENABLE_CHAOS_TESTS=true`). `delaySeconds` pauses before a model call;
`postModelDelaySeconds` pauses after the model returns but before its step is
saved:

```bash
curl -sS -X POST http://localhost:8000/dev/chaos/process-manager/tasks \
  -H 'content-type: application/json' \
  -H 'Idempotency-Key: triage-demo-001' \
  -d '{"ticketId":"<open-ticket-id>","sessionId":"triage-demo","delaySeconds":10,"postModelDelaySeconds":30}' | jq
```

Poll `GET /agent-processes/{processId}`. When the agent logs
`Support triage model returned`, force-delete the agent pod during the
30-second pause. The temporary PostgreSQL claim expires, then another worker
retries the process. In the events endpoint, step 1 should show
`AgentProcessAttemptStarted` followed by `AgentProcessLeaseRecovered` (the
expired worker claim was detected). There should be only one
`SupportTriageStepCompleted` event for step 1, followed by step 2. Earlier
completed steps should not run again.

To switch Kind back to polling, set `PROCESS_MANAGER_DISPATCH=poll` in
`k8s/apps.yaml` and let Tilt redeploy the agent. Both modes use the same process
and event tables and API endpoints.
