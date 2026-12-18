# Strands and Dapr resilience

**Status:** initial adapter decision recorded; recovery and governance experiments remain
**Branch:** `strands`
**Reviewed:** 10 December 2026

## Context

Strands is an agent SDK. It runs the model/tool loop and can save or restore
conversation state through session managers, but it is not a durable job
scheduler. If a worker process exits, an in-memory agent cannot continue from
the exact Python instruction where it stopped.

Dapr Workflows can persist orchestration progress between activities, retry
incomplete activities, and wait for timers or external events. They do not
make a remote model call or tool side effect atomic with workflow history. If an
operation succeeds and the worker dies before recording its result, the
operation can run again.

## Goal

For accepted asynchronous work, we want to:

- keep a durable identity and visible status for the task;
- recover from a worker restart at a known committed boundary;
- avoid repeating business mutations, or detect and reconcile repeats;
- let users reconnect to status and progress after a browser or API disconnect;
- preserve conversation snapshots separately from orchestration history.

We do **not** expect identical model output after a retry, one-time provider
billing, or recovery of token events that existed only in worker memory.

## Conclusion

Use Strands session management with RustFS/S3 for conversation snapshots. Use
Dapr Workflows selectively when the work needs durable multi-step coordination,
delayed retries, a human approval wait, or a long timer. Keep simple synchronous
chat turns as direct Strands calls when that coordination adds no value.

Dapr recovers workflow progress **between recorded activities**. The current
`strands-dapr` adapter runs one whole Strands turn as one activity, so a worker
failure during that turn can repeat the whole turn. Dapr does not yet provide
this adapter with a recovery point inside the turn. The separate PostgreSQL
process-manager experiment commits each registered handler transition; it can
resume after the last committed transition, but may repeat the currently
uncommitted handler. Both designs need idempotent or reconcilable external
mutations. Compare them with crash tests before choosing a general pattern.

Keep AgentLTL at the Strands tool-dispatch boundary for procedural governance.
Keep live token and UI events on a separate reconnectable event stream; workflow
completion is not a token stream.

## Proposed architecture at a glance

```mermaid
flowchart LR
  Portal[React portal] -->|submit turn| API[FastAPI API]
  Portal <-->|SSE status and UI events| API
  API -->|turn ID, status, outbox| AppDB[(PostgreSQL application data)]
  API -->|start and query workflow| Sidecar[Dapr sidecar]
  Sidecar --> Workflow[Dapr Workflow]
  Workflow --> Worker[Strands worker and Dapr sidecar]
  Worker -->|session snapshots and artifacts| S3[(RustFS S3 API)]
  Worker --> Model[Model provider]
  Worker --> Hooks[AgentLTL tool hooks]
  Hooks --> Tools[Business APIs and MCP tools]
  Hooks -->|policy state and audit| AppDB
  Worker -->|progress events| Bus[Dapr Pub/Sub or event channel]
  Bus --> API
  Workflow -->|workflow history and status| WorkflowDB[(PostgreSQL workflow store)]
```

### Component responsibilities

| Component | Owns | Keep out of it |
| --- | --- | --- |
| React portal | Chat UI, reconnecting, rendering approved A2UI/OpenUI component types | Durable workflow state |
| FastAPI API | Authentication, validation, stable turn IDs, idempotency, status queries, SSE | Long-running model/tool execution |
| Strands | Agent behavior, model/tool protocol, prompt/context, session snapshot serialization | Durable orchestration across process loss |
| Dapr Workflow | Step order, activity results, retries/timers, external waits, terminal workflow status | Large transcripts or permanent audit records |
| RustFS (S3-compatible) | Strands session snapshots and large artifacts; accessed directly by the worker | Ticket truth or workflow history |
| PostgreSQL application data | Turn metadata, idempotency, session concurrency, governance state/audit, tool-effect ledger, optional outbox | Strands transcript blobs or Dapr history |
| PostgreSQL workflow store | Dapr workflow history and state | Business records and permanent compliance audit |
| AgentLTL | Procedural checks over proposed/completed tool calls | Authentication, authorization, sandboxing, or downstream API controls |
| Kubernetes | Process supervision, placement, scaling, service discovery | Resuming agent work by itself |

For local Kind, one PostgreSQL server may host separate databases or roles for
application data and Dapr workflow state. Validate the Dapr PostgreSQL v2
component with this cluster's Dapr 1.19.3 and PostgreSQL 19 before replacing
the current Redis workflow store. Keep the logical stores and credentials
separate. Kind's single-node cluster is for development, not high availability.

## How an asynchronous turn should work

1. The API assigns a stable `turn_id`, records the request, and writes an outbox
   item in the same PostgreSQL transaction.
2. An outbox dispatcher starts a Dapr workflow using that stable ID. The
   workflow receives IDs and small control data, not the full transcript.
3. A worker restores the Strands session snapshot from RustFS and runs the
   agent step. Strands owns model/tool behavior; AgentLTL checks each proposed
   tool call before tool code runs.
4. The worker writes the updated session snapshot and returns a small result or
   object reference. Dapr records the activity result and advances the workflow.
5. The workflow can wait for an authenticated approval event or timer, then
   invoke a separate idempotent mutation activity.
6. Progress events travel separately to the API, which exposes a reconnectable
   stream to the portal. Workflow history answers “what durable step finished?”;
   the event stream answers “what should the user see now?”

Use the `turn_id` plus a stable tool-call or business-operation ID as an
idempotency key where the downstream API supports it. A transaction/outbox or
reconciler is needed because recording a turn and scheduling a workflow are not
one atomic operation. Keep workflow payloads small: store prompts, transcripts,
model outputs, and large tool artifacts in RustFS and pass references.

## Example: ticket triage and approval

This is the proposed durable journey used to test the design. It is not fully
implemented yet.

```mermaid
sequenceDiagram
  actor Customer
  participant Portal as React portal
  participant API as FastAPI API
  participant DB as PostgreSQL app data
  participant WF as Dapr workflow
  participant Agent as Strands triage agent
  actor Reviewer

  Customer->>Portal: Submit support ticket
  Portal->>API: Create ticket and triage request
  API->>DB: Save ticket + outbox in one transaction
  API-->>Portal: Ticket created, triage pending
  API->>WF: Start workflow using stable triage ID
  WF->>Agent: Read ticket and draft response
  Agent->>API: Read ticket through API
  Agent-->>WF: Summary and proposed response
  WF->>API: Save proposal for ticket version
  WF-->>Portal: Awaiting approval
  Reviewer->>API: Approve exact proposal version
  API->>DB: Record authenticated approval
  API->>WF: Raise approval event
  WF->>API: Record notification with idempotency key
  WF-->>Portal: Sent or complete
```

The ticket remains the business record. A separate triage record tracks the
ticket version, workflow ID, proposal, and status (`pending`, `triaging`,
`awaiting_approval`, `approved`, `sent`, `rejected`, or `failed`). Approval is
bound to the exact proposal version. RustFS holds conversation snapshots;
PostgreSQL holds ticket, approval, and notification receipt records; Dapr holds
workflow execution history.

Keep the first triage agent read-only: it may read the ticket and propose a
response, but cannot amend/cancel the ticket or send the response. The API
checks ticket version and approval identity. A final notification is a separate
idempotent API operation.

### Expected outcomes at failure boundaries

| Failure point | Expected outcome | Required protection |
| --- | --- | --- |
| Ticket commit succeeds, workflow scheduling fails | Ticket remains; triage stays pending until dispatch retries | PostgreSQL outbox and deterministic workflow ID |
| Worker dies during model generation | If retried, the incomplete activity may run again; provider cost may repeat, but no customer mutation has happened | Bounded retries and timeouts; keep triage read-only |
| Proposal saves, then activity result is not recorded | Retry reads the same proposal instead of creating a second one | Idempotent proposal upsert keyed by ticket/version/triage ID |
| User approves while workflow is down | Approval is recorded and shown as pending delivery | Authenticated approval record plus outbox/event retry |
| Notification succeeds, then worker dies before Dapr records success | Activity may redeliver; API returns the original receipt | Unique idempotency key from triage ID and approved proposal hash |
| Ticket changes while approval is pending | Old proposal cannot be approved for the new ticket version | Version check; start new triage if needed |
| Reviewer never responds | Workflow becomes review-expired; nothing is auto-approved or sent | Durable timer and visible terminal/pending status |

### What each recovery mechanism provides

| Mechanism | Recovery point | What can still repeat |
| --- | --- | --- |
| Strands session snapshot | Last persisted conversation/session snapshot | Current in-flight model call or tool action; application decides what to rerun |
| Dapr workflow history | Last completed workflow activity | Current incomplete activity, including its model/tool work |
| PostgreSQL process manager | Last committed handler transition/event | Current handler before its transition commits |
| Idempotent API mutation | Previously recorded business operation | Does not prevent repeated model calls; depends on API honoring the key |

## What the failure scenarios tell us

- **Worker/pod dies between completed Dapr activities:** replay can reuse
  recorded activity results. Keep workflow/activity registrations compatible
  across replacement replicas.
- **Worker dies during a model request:** the activity may be redelivered. The
  provider call can be billed twice if the response was not durably recorded.
- **Tool succeeds before activity completion is stored:** the tool can run
  again. Use a stable idempotency key or reconcile the operation before retry.
- **Provider throttles or is unavailable:** durable timers can schedule bounded
  retries without holding a worker. Classify permanent errors and expose
  terminal failures.
- **Browser closes or reviewer is slow:** a durable workflow wait survives the
  disconnect; the API must expose reconnectable status and enforce approval
  identity and timeout policy.
- **Two turns race on one session:** a workflow per turn does not serialize
  session writes. Add a PostgreSQL session lock or optimistic version check.
- **PostgreSQL, RustFS, node, or cluster is unavailable:** Dapr history only
  survives worker restarts while its state store is available. Operate and
  back up the stores; local Kind is not an HA design.
- **Conversation grows large:** keep transcripts and artifacts in S3. Dapr
  history should contain compact activity inputs/results and object references.

Strands `SnapshotSessionManager` can save after an invocation or after each
message. Message-level snapshots narrow the lost-work window at the cost of
more storage writes. These snapshots are session state, not Dapr workflow
checkpoints.

## Lessons from the Diagrid reference implementation

We inspected `diagrid==0.5.5` as a design reference; we are not copying its
implementation.

- Its workflow separates history load/save, model calls, and individual tool
  calls into activities. This gives Dapr more durable boundaries than one
  whole-turn activity.
- It stores conversation history through a Dapr state store while activity
  inputs/results also enter workflow history. This design instead uses
  RustFS/S3 for snapshots and keeps Dapr history small.
- It catches model/tool exceptions and can return error-shaped values, making
  those activities look completed to Dapr. Our adapter must distinguish a
  handled business error from a retryable activity failure.
- Fine-grained activities still have at-least-once effects. A crash after a
  remote operation succeeds but before its result commits can repeat it.
- Its runner drives lower-level Strands model/tool interfaces. That creates
  version coupling and does not provide token-by-token workflow durability.
  Any finer-grained adapter needs explicit compatibility and streaming tests.

## AgentLTL governance

AgentLTL is intended for procedural rules such as “validate the recipient before
sending”, “approval must precede dispatch”, “do not send twice”, or “poll until
READY”. Its `Enforcer` can check proposed calls, track completed calls, serialize
state, and verify a trace. It is **not** an authorization system, sandbox, or
network boundary. APIs and tools still enforce identity, permissions, input
validation, and least privilege.

### Enforcement boundary

1. Trusted application policy selects and pins the policy version and
   governance scope (turn, session, or business process) before scheduling.
   The model cannot choose or weaken its policy.
2. Before a Strands tool runs, the adapter canonicalizes its name and arguments
   and calls `Enforcer.check`. A denied call never reaches tool code. `ASK`
   requires an authenticated human approval path; the model cannot approve
   itself.
3. After a tool completes, record the normalized call and a suitably redacted
   result. Blocked or incomplete calls are not recorded as completed actions.
4. Check termination obligations and verify the final trace. Compliance scores
   do not replace fail-closed checks for mandatory rules.

All tools, including MCP tools and nested-agent tools, must use this boundary.
For the first prototype, serialize calls within a turn so trace order is clear.
Parallel tool batches need explicit all-or-nothing semantics and tests.

`Enforcer` state affects later decisions. Keep separate state per governance
scope, pin policy versions, and persist the minimum state and redacted audit in
PostgreSQL. For Dapr, make governance decisions idempotent activities with
stable decision/event IDs. Keep full traces and sensitive tool data out of
workflow history. Bind approval to the exact action and arguments so the model
cannot substitute a different operation after approval.

The current `AgentLTLHooks` uses Strands `BeforeToolCallEvent` and
`AfterToolCallEvent`, creates a fresh Enforcer per invocation, increments its
generation after each model response, and records completion status. Calls are
sequential and the returned summary omits arguments and outputs. No policy
formulas are configured yet, so calls are currently allowed: the hook is wired
but does not yet provide active policy coverage.

## Current prototype

| Area | Implemented | Still needed for the target |
| --- | --- | --- |
| Dapr adapter | One workflow per accepted turn; one activity runs a complete Strands turn | Explicit durable triage steps and recovery tests at each boundary |
| Session storage | Strands snapshot manager writes directly to RustFS/S3 | Retention, cleanup, concurrency policy, and restore testing under failure |
| Ticket example | Ticket CRUD, React list/form, and Strands tools using API routes | Triage record, proposal/approval lifecycle, notification ledger, and outbox |
| Governance | AgentLTL hooks at tool dispatch | Real policy formulas, pinned policy versions, durable audit, and restart/replay validation |
| Chat progress | Local status polling | Reconnectable progress events and token/A2UI/OpenUI event contract |

`packages/strands-dapr` owns workflow execution; `packages/strands-governance`
owns AgentLTL hooks; `packages/api/src/api/agent_app.py` composes them. The
workflow activity currently has no retry policy. A worker failure after a
model/tool action can fail the workflow, and a manually retried turn can repeat
that action. Do not enable automatic retries for mutating agent turns until
the APIs have stable idempotency keys or an operation ledger. The current agent
can amend or cancel a ticket through its API tool; the read-only triage journey
above is the safer next slice.

The current prototype versions recorded for this decision are Dapr Python SDK
1.19.0, Strands 1.69.0, AgentLTL 0.2.1, and RustFS S3-compatible storage.

## Decision record

### Initial adapter decision (10 December 2026)

- Keep `strands-dapr` separate from `strands-governance`; let the application
  compose them. Neither package depends on FastAPI.
- Use one project-owned Dapr Workflow per accepted turn and one activity for
  the complete Strands invocation.
- Use Strands `SnapshotSessionManager` with direct RustFS S3 storage. Put S3
  object keys—not transcripts—in workflow input/output.
- Attach AgentLTL through Strands' public tool hooks and serialize tool
  execution for the initial prototype.

This is the smallest useful async integration using supported Strands and Dapr
APIs. It does not claim in-flight turn recovery or exactly-once model/tool
calls. The S3 write and Dapr scheduling are not one transaction, workflow IDs
are currently generated per request, and the prototype has no distributed
per-session lock. S3 objects and workflow history need separate retention
policies.

### Deferred choices

- Whether to evolve the adapter into a cycle/step-level workflow.
- Whether PostgreSQL will hold the tool idempotency ledger and governance audit.
- Production workflow-state HA and retention.
- How token deltas and A2UI/OpenUI events are persisted and reconnected.
- Whether Dapr Workflows or the PostgreSQL process manager is the general
  pattern; compare both with representative crash tests.

The Diagrid runner is not adopted because it bypasses Strands hook dispatch
and can convert activity exceptions into successful activity outputs. Splitting
every model/tool call into activities is deferred: the pinned Strands checkpoint
API pauses at `after_model`/`after_tools`, but does not by itself make each tool
inside a batch a durable Dapr activity. A safe fine-grained adapter needs an
explicit, versioned tool executor/ledger boundary.

## Next investigation steps

1. **Confirm the Strands baseline:** test snapshot restore before, during, and
   after a turn with RustFS; check recovery of messages and tool state.
2. **Set the failure contract:** define acceptance semantics, duplicate model
   cost tolerance, tool idempotency, retry budget, session ordering, retention,
   and behavior during provider/store outages.
3. **Compare recovery approaches:** crash the whole-turn Dapr activity and the
   PostgreSQL process manager at matching boundaries; count repeated model
   calls and external effects.
4. **Validate storage:** test RustFS S3 compatibility, concurrent snapshots,
   backup/restore, and separate app/workflow PostgreSQL databases.
5. **Choose the chat event contract:** test SSE reconnects, ordering, token
   deltas, and A2UI/OpenUI events through Pub/Sub or a persisted event cursor.
6. **Exercise governance:** add representative policies for approval-before-send
   and duplicate-send prevention; restart at check/action/audit boundaries.
7. **Record the decision:** choose Strands-only, selective Dapr, or a broader
   workflow pattern only after the crash and concurrency evidence is reviewed.

## References

- [Strands Python session management](https://strandsagents.com/docs/user-guide/sdk/agents/session-management/index)
- [Strands Python snapshot session manager](https://strandsagents.com/docs/api/python/strands.session.snapshot_session_manager/index)
- [Strands Python S3 storage](https://strandsagents.com/docs/api/python/strands.storage.s3_storage/index)
- [Dapr Workflow replay, activities, retries, and limitations](https://docs.dapr.io/developing-applications/building-blocks/workflow/workflow-features-concepts/)
- [Dapr Workflow architecture and supported state stores](https://docs.dapr.io/developing-applications/building-blocks/workflow/workflow-architecture/)
- [Dapr state store support matrix](https://docs.dapr.io/reference/components-reference/supported-state-stores/)
- [Dapr PostgreSQL v2 component](https://docs.dapr.io/reference/components-reference/supported-state-stores/setup-postgresql-v2/)
- [Diagrid Strands integration guide](https://github.com/diagridio/python-ai/blob/main/diagrid/agent/strands/README.md)
- [Diagrid Strands integration source tree](https://github.com/diagridio/python-ai/tree/main/diagrid/agent/strands)
- [AgentLTL Python library](https://agentltl.github.io/python/)
- [AgentLTL runtime enforcement API](https://agentltl.github.io/python/api/enforcement/)
- [AgentLTL tool-trace model and limits](https://agentltl.github.io/concepts/)
