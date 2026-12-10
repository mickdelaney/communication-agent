# Strands and Dapr resilience investigation

**Status:** initial adapter decision recorded; recovery and governance experiments remain
**Branch:** `strands`
**Reviewed:** 10 December 2026

## Question and current conclusion

The claim that “Strands is not fault tolerant” is too broad. Strands is an agent SDK, not a durable job scheduler. A basic in-memory agent loses its live process state when its process exits. The current Python SDK also provides session managers and snapshots: these can restore saved conversation and agent state after a restart, with a choice of saving after an invocation or after each message. An S3 storage backend is available for snapshot persistence. This protects saved session state; it does not make an in-flight model call or tool side effect exactly-once or resume the agent at an arbitrary instruction.

Dapr Workflows can durably coordinate a multi-step turn, record completed step results, retry work, wait for timers or external events, and replay the orchestration after a worker or sidecar restart. Activities are at-least-once. Dapr cannot atomically commit a remote model call or arbitrary tool side effect together with its workflow history, so an ambiguous failure can cause that operation to run again. Idempotency, reconciliation, and explicit retry policy remain application responsibilities.

**Working recommendation:** use Strands session management for conversation/session snapshots and direct S3-compatible storage for those snapshots. Use Dapr Workflows selectively for asynchronous, multi-step work that needs durable progress, delayed retries, human approval, or long waits. Put AgentLTL's `Enforcer` at the tool-dispatch boundary to govern procedural rules over tool-call traces. Keep a simple conversational turn as a direct Strands invocation when durable orchestration does not add value. Keep live token/UI events on a separate stream; workflow completion is not a token stream.

The prototype is split across two packages: `packages/strands-dapr` owns workflow execution and Strands session storage, while `packages/strands-governance` owns AgentLTL's Strands hooks. `packages/api/src/api/agent_app.py` composes them at the HTTP boundary. The adapter uses Dapr Python SDK 1.19.0, Strands 1.69.0, AgentLTL 0.2.1, and RustFS as S3 storage. This is a narrow decision for the first working slice; it does not select the architecture for all production agent workloads.

## What “fault tolerant” means here

We need to state the failure boundary. The useful target is not that an agent never fails; it is that accepted work has a durable identity and visible state, recoverable work can resume from a known checkpoint, duplicate external effects are prevented or reconciled, and users can safely retry or continue after interruption.

The target does **not** promise that a model produces the same answer after a retry, that a provider request is billed only once, or that Dapr can recover a token stream that was only held in worker memory.

## Failure scenarios and the value of Dapr

| Failure | Strands session persistence alone | Potential Dapr value | Remaining application work |
| --- | --- | --- | --- |
| API process dies before a turn is durably scheduled | Cannot tell whether the request was accepted | Workflow can run after scheduling | Persist the turn/idempotency key and reconcile the DB-to-workflow scheduling gap, preferably with an outbox |
| Agent worker or pod dies between completed steps | Can restore the last saved session snapshot, then the application must decide what to run again | Replays orchestration from recorded history and skips activity results already committed to history | Run identical workflow/activity registrations on replacement replicas; preserve workflow code compatibility |
| Worker dies during a model request | Restores the last session snapshot, which may predate the current model result | Redelivers an incomplete activity; completed earlier activities can be reused | The provider call may be repeated and billed again if the response was received but not durably recorded; bound timeout/retry budgets |
| Tool succeeds, then worker dies before its activity result is committed | Session snapshot may not include the tool result | Dapr can redeliver the activity | Give side-effecting tools a stable idempotency key and reconcile ambiguous results; use an approval step for high-impact actions |
| Provider throttles or is unavailable | SDK/provider retries may cover transient request faults but do not persist a job across process loss | Durable delayed retries and timers can keep a job pending without holding a worker | Classify transient vs permanent errors, set bounded backoff and deadlines, and surface terminal failure |
| User closes the browser or waits for approval | Does not manage the durable job lifecycle | External events and timers fit durable waits | Persist job status and expose reconnectable status/events through the API |
| Two turns for one session run concurrently on different replicas | Snapshot writes can race or overwrite each other | A workflow per turn does not itself serialize all turns for a session | Enforce per-session ordering/locking or optimistic version checks, e.g. in PostgreSQL |
| Database, object store, node, or cluster is unavailable | No protection beyond that service's own durability | Workflow history survives worker restarts only while its backing state store is available | Back up and operate PostgreSQL/RustFS; Kind's single-node cluster is a development environment, not an HA design |
| Conversation/history grows large | Strands session storage can keep full snapshots in S3 | Workflow history records step inputs/results, but is not a transcript archive | Keep prompts, model outputs, tool payloads, and large artifacts out of workflow event payloads; store references and apply retention |

Strands `SnapshotSessionManager` defaults to saving the latest snapshot after an invocation. Its message-level save strategy narrows the loss window but increases storage writes. An immutable snapshot trigger can provide restore points. These are session checkpoints, not Dapr workflow checkpoints.

## What the Diagrid integration teaches us

We inspected the installed `diagrid==0.5.5` Strands runner as a design reference; we are not proposing to copy its code. Its workflow separates history load/save, model calls, and individual tool calls into Dapr activities, then loops over those activity results. That boundary explains how Dapr can skip model/tool steps whose results have already been recorded and restart later steps after a worker restart.

The implementation also highlights the questions our design must answer:

- Its conversation history is stored separately through a Dapr state store, while activity inputs and results also enter Dapr workflow history. It does not use Strands' S3 session manager. We should put session snapshots in RustFS/S3 and keep Dapr history small.
- The inspected runner catches model and tool exceptions and returns error-shaped values from the activity. Dapr therefore sees these as completed activities, not failures for a workflow retry policy. A replacement adapter must distinguish a handled business error from a retryable activity failure and let retryable failures reach Dapr as failures.
- Splitting model and tool calls into activities gives useful durable boundaries, but it does not make those calls exactly-once. A crash after a remote operation succeeds but before its completion is recorded leaves an ambiguous operation that can be repeated.
- The runner drives lower-level Strands model/tool interfaces to make each step an activity. It does not persist or stream each model token as a workflow event. This creates version-coupling and streaming design work that must be tested against the Strands public API we pin.

Diagrid’s public docs describe the same general pattern: the control loop becomes a workflow and each model/tool operation becomes an activity. Their claims should be evaluated against the guarantees above, rather than read as exactly-once execution.

## Proposed responsibility split

| Component | Owns |
| --- | --- |
| React portal | Chat UI, reconnecting to an event stream, rendering approved A2UI/OpenUI component types |
| FastAPI API | Authentication/validation, stable turn IDs, idempotency, synchronous chat endpoints, SSE endpoint, turn/status queries |
| Strands | Agent behavior, model/tool protocol, prompt/context handling, session snapshot serialization and restoration |
| AgentLTL | Runtime and post-run evaluation of procedural constraints over proposed/completed tool calls |
| RustFS (S3-compatible) | Strands session snapshots and large conversation/tool artifacts; accessed directly by the agent service using the S3 API |
| PostgreSQL 19 | Relational conversation/turn metadata, idempotency records, per-session concurrency/version control, governance state/audit, tool-side-effect ledger and optionally a scheduling outbox |
| Dapr Workflow | Durable orchestration state: step order, retry timers, external waits, activity completion results, terminal workflow status |
| Dapr Pub/Sub or an equivalent event channel | Progress and UI events from worker to API/SSE clients; delivery/reconnect semantics need a prototype decision |
| Kubernetes | Process supervision, placement, scaling and service discovery; it restarts containers but does not resume agent work by itself |

For local Kind, one PostgreSQL server can host separate databases or roles for application data and Dapr workflow state. The Dapr PostgreSQL v2 state component is listed as supporting Workflow and actors. Validate it with this cluster’s Dapr 1.19.3 and PostgreSQL 19 before replacing the current Redis workflow state store. Keep workflow state logically separate from app tables and credentials. In production, use a managed/HA database and define workflow-history retention; do not treat workflow history as permanent audit or chat storage.

### Proposed topology

```mermaid
flowchart LR
  UI[React portal] -->|POST turn| API[FastAPI API]
  UI <-->|SSE progress / A2UI| API
  API -->|turn metadata, idempotency, session version| APPDB[(PostgreSQL app DB)]
  API -->|schedule / query| DAPI[Dapr sidecar]
  DAPI --> WF[Dapr Workflow runtime]
  WF -->|durable step dispatch| WORKER[Strands worker + Dapr sidecar]
  WORKER -->|snapshot read/write| S3[(RustFS S3 API)]
  WORKER --> MODEL[Model provider]
  WORKER --> GOV[AgentLTL Enforcer at tool dispatch]
  GOV --> TOOLS[External tools]
  GOV -->|governance state and audit| APPDB
  WORKER -->|progress events| BUS[Dapr Pub/Sub or event channel]
  BUS --> API
  WF -->|workflow history and status| WFDB[(PostgreSQL workflow DB)]
```

The API should assign a stable `turn_id` before scheduling. A transaction/outbox or a reconciler closes the gap between recording the turn in PostgreSQL and scheduling the Dapr workflow. The workflow carries IDs, small control data, and S3 object/version references—not the full transcript. The Strands worker restores the session snapshot, processes the turn, and writes the updated session directly to RustFS. Side-effecting tools use the `turn_id` plus a tool-call ID as an idempotency key where the downstream system supports it.

Progress events and workflow state serve different purposes. Workflow state answers “what durable step is running or finished?” The SSE stream answers “what should the user see now?” Model token deltas and A2UI/OpenUI messages need an event channel with a reconnect policy; they should not be used as workflow history. The portal should render only validated component types from a fixed catalog.

## Concrete prototype journey: ticket triage and approval

Use one support-ticket flow to test the durable boundary. A customer submits a ticket; an agent reads it and drafts a triage summary and response; a person reviews and approves that exact draft; the system records the approved response as sent. The final send is a local, idempotent notification record in this prototype, so the workflow can exercise the side-effect boundary without depending on an email provider.

### Ownership and records

- `support_tickets` remains the source of truth for customer-submitted ticket fields and lifecycle (`open` or `cancelled`). `packages/domain` owns its ORM model and lifecycle rules. The API is the only boundary used by the portal, agent tools, and workflow activities; those callers do not connect to PostgreSQL directly.
- A separate triage record tracks asynchronous work for a particular ticket version: `workflow_id`, ticket ID and version, status (`pending`, `triaging`, `awaiting_approval`, `approved`, `sent`, `rejected`, or `failed`), summary, proposed response, and timestamps. This avoids turning workflow execution status into ticket status.
- Approval records the actor, timestamp, triage ID, and hash/version of the exact proposed response. The notification receipt stores a unique idempotency key and outcome. The workflow database stores Dapr's execution history separately from these business records.
- RustFS stores Strands conversation snapshots and any large artifacts. It does not store ticket truth, approval decisions, or workflow execution history.

### Request path

```mermaid
sequenceDiagram
  actor Customer
  participant Portal as React portal
  participant API as FastAPI API
  participant DB as PostgreSQL app data
  participant WF as Ticket workflow (Dapr)
  participant Agent as Strands triage agent
  actor Reviewer
  participant Store as RustFS

  Customer->>Portal: Submit support request
  Portal->>API: POST /support/tickets
  API->>DB: Save ticket + triage request/outbox in one transaction
  API-->>Portal: 201 ticket + triage status pending
  API->>WF: Start workflow using stable triage ID
  WF->>API: Read ticket through API
  WF->>Agent: Analyze ticket and draft response
  Agent->>API: Read ticket (no direct database access)
  Agent->>Store: Save conversation snapshot
  Agent-->>WF: Summary + proposed response
  WF->>API: Save proposal for ticket version
  WF-->>Portal: Status awaiting approval
  Reviewer->>Portal: Approve this exact response
  Portal->>API: POST approval with triage ID + proposal version
  API->>DB: Record authenticated approval
  API->>WF: Raise approval event
  WF->>API: Record notification with idempotency key
  WF-->>Portal: Status sent / complete
```

The workflow owns the ordering and waiting: load the ticket, request a triage draft, save the proposal, wait for approval with a timeout, then perform the notification activity. The Strands agent owns the language-model reasoning inside the triage step. Keep this first agent activity read-only: it can read the ticket and return a proposal, but cannot amend or cancel the ticket or send a response. That makes a repeated triage call safe apart from possible duplicate model cost. The API validates that the proposal is for the current ticket version and that an approval refers to that exact proposal.

The portal can poll the triage status using the existing local-development pattern. Reconnectable progress events and token streaming are a later UI concern; they are not required to test durable waiting and resumption.

### Failure and retry behavior

| Boundary | Expected behavior in this slice |
| --- | --- |
| Ticket commit succeeds but workflow scheduling fails | Ticket remains persisted and triage remains `pending`; an outbox dispatcher retries scheduling. A deterministic triage/workflow ID makes duplicate dispatch recognizable. |
| Worker fails while the model is generating a proposal | Dapr can redeliver the incomplete activity. The model call may be repeated and billed again; no customer-visible side effect has occurred yet. |
| Worker fails after proposal is saved but before activity completion is recorded | Proposal upsert is idempotent for `(ticket_id, ticket_version, triage_id)`. Workflow retries read the same proposal rather than creating a second one. |
| User approves while workflow is down | Approval is recorded in PostgreSQL and an outbox/event dispatcher re-raises the event until the workflow consumes it. The UI shows approval as recorded, not yet sent. |
| Notification activity succeeds but its result is not recorded in Dapr history | The API's unique idempotency key (triage ID + approved proposal hash) returns the original notification receipt on redelivery; it does not create a second send. |
| Ticket is amended or cancelled while triage waits | Approval is rejected as stale unless the ticket version still matches the proposal. Start a new triage for the new version if desired. |
| Reviewer never responds | A Dapr timer moves the triage to an expired/review-needed state; it does not auto-approve or send. |

An approval must be authenticated by the API and bound to an immutable proposal. AgentLTL can enforce the procedural rule “notification must follow approval,” but it is not the approval authority: the API and database enforce the reviewer identity, ticket version, proposal hash, and one-time notification receipt.

### Current implementation versus this target

The current prototype has ticket CRUD, a portal list/form, and Strands tools that call those API routes. `packages/strands-dapr` currently runs one complete Strands turn as one Dapr activity. `packages/workflow` currently contains only its service health endpoint; the old order payload and analyse sample have been removed. There is no triage record, approval endpoint, workflow wait, outbox, or notification ledger yet. The agent can currently amend or cancel a ticket directly through its API tool.

That direct mutation is useful for the first end-to-end demo, but it does **not** meet the retry contract above: if the ticket API commits and the agent activity then fails before Dapr records completion, the whole agent activity may run again. Do not enable automatic activity retries for mutating agent turns until tool operations have stable idempotency keys or an operation ledger. The ticket triage workflow is the next slice that tests safe, durable multi-step work and human approval explicitly.

### Smallest next implementation slice

1. Add the triage, approval, and notification receipt records to `packages/domain`; retain `support_tickets` as the business record.
2. Add API operations for starting triage, reading its status/proposal, approving or rejecting a specific proposal, and idempotently recording the notification outcome.
3. Move the sample Dapr runtime in `packages/workflow` to a ticket-triage workflow with explicit activities and a durable approval event/timer. Keep orchestration code free of database and model-provider calls.
4. Have the API dispatch Dapr workflow requests and approval events. Use a small PostgreSQL outbox for ticket-submit-to-workflow scheduling and approval-event delivery so a process restart cannot lose the request between the DB commit and Dapr call.
5. Add a read-only Strands triage invocation that returns structured summary/proposed-response data. Retain AgentLTL hooks; add the approval-before-notification policy at the actual notification tool boundary.
6. Extend the portal with triage status, proposal review, and approve/reject controls. Keep the current chat flow as a separate agent interaction.
7. Exercise restarts at model, proposal-save, approval-wait, and notification boundaries. Confirm duplicate model calls are visible, proposal/approval state is stable, and notification receipts are unique.

For this prototype, the outbox and receipt can live in the same PostgreSQL instance as tickets, in separate tables. The Dapr workflow state store should remain a separately configured logical store/database. This is enough isolation to test recovery without introducing another database product or a production-scale message platform.

## Agent governance with AgentLTL

AgentLTL is a good fit for **procedural governance**: rules such as “validate the recipient before sending”, “approval must precede dispatch”, “do not send twice in one turn”, or “poll until READY before processing”. Its Python library offers an `Enforcer` for arbitrary agent loops, pre-execution decisions, a completed-call trace, severity modes, state serialization, and post-run trace verification. The documentation does not provide a Strands-specific adapter, so the integration belongs in our Strands tool-dispatch adapter.

AgentLTL is not by itself an authorization system, sandbox, or network boundary. It judges the tool names, arguments, and results presented to it. It cannot see what a permitted tool does internally, prevent a tool from making an unauthorized downstream call, or protect a side effect that bypasses the gated dispatcher. Each tool/API must still enforce tenant identity, permissions, input validation, and least privilege. AgentLTL should add procedural policy on top of those controls.

### Enforcement path

1. The API or trusted application policy selects a policy set for the tenant, user, and action. Pin its immutable version and a governance scope ID (turn, session, or business workflow) in PostgreSQL before scheduling. Never let the model choose or weaken its own policy.
2. Strands proposes a tool call. Before any tool code runs, the adapter canonicalizes the public tool name and arguments and passes them to `Enforcer.check`. A denied call must not reach the tool. For a recoverable `SOFT_BLOCK`, return the structured repair feedback to the model. For a hard/persistent block, stop or continue only with a safe alternative. `ASK` requires a separately authenticated human approval path; the model cannot approve itself.
3. When the tool returns, call `record_completed` with the normalized call and a suitably redacted result. A tool that was blocked or never completed must not be recorded as a completed action. Record the decision, policy version, tool-call ID, workflow/activity ID, and outcome in an append-only governance audit trail.
4. Before returning a final answer, use `check_termination` for any final-answer obligations. After completion, run `verify_trace` for a reportable compliance result. A compliance score is useful for measurement; it must not replace fail-closed enforcement for mandatory rules.

All tools—including MCP tools and tools reached through nested agents—must pass through this boundary. For an initial prototype, serialize proposed tool calls within a turn so the trace order and durable state transitions are unambiguous. If Strands proposes a parallel batch, either reject/serialize it or explicitly use AgentLTL's all-or-nothing `check_chain` semantics and test how the resulting completions are recorded. Do not assume a wrapper on only the top-level Strands tools covers tools a nested agent can call directly.

### Governance state, replay, and human approval

The `Enforcer` is stateful: its trace, counters, and override pointer affect later decisions, and its state can be round-tripped as JSON. Use a distinct state per governance scope; do not keep one mutable process-wide enforcer shared across tenants or sessions. Persist a pinned policy version and the minimum state needed to resume in PostgreSQL. Tool arguments/results can contain personal or confidential data, so redact or minimize them in the audit record and apply retention controls.

The prototype uses Strands `BeforeToolCallEvent` and `AfterToolCallEvent` hooks in `AgentLTLHooks`. It creates a fresh Enforcer per invocation, increments its generation after each model response, checks each proposed tool call before execution, and records completed calls with only result status. Tool execution is sequential so AgentLTL trace order is unambiguous. The returned tool-call summary contains names, IDs, and status; it omits arguments and outputs. No policy formulas are configured yet, so calls are allowed until application policies are added. AgentLTL is wired at the correct boundary, but the prototype does not claim active policy coverage yet.

For Dapr workflows, implement the governance check as an idempotent activity (or inside a tool activity whose decision is returned as a durable result). Keep the deterministic workflow function free of database reads, policy reloads, and other non-deterministic calls. The activity should use a stable decision/event ID and a database transaction so redelivery returns the same stored decision rather than advancing counters twice. The workflow history should carry compact decision/result references, not the full AgentLTL trace. Pinning policy version prevents a retry or replay from silently changing rules partway through a run.

Tool execution remains a separate at-least-once boundary. Use a stable downstream idempotency key and a PostgreSQL side-effect ledger where possible; otherwise reconcile uncertain outcomes before retrying. For an `ASK` decision, let the workflow record a pending-approval state, wait for an authenticated external event with a timeout, then re-evaluate/resume according to an explicit approval rule. Store who approved, what was approved, the policy version, and when. An approval must be bound to the exact proposed action and arguments so the model cannot substitute a new action after approval.

### What AgentLTL can and cannot govern

| Concern | AgentLTL contribution | Additional control needed |
| --- | --- | --- |
| Required tool order, counts, gates, and branch choice | Runtime pre-execution checks and post-run verification | Correct, stable tool naming and complete trace coverage |
| Never invoke a high-impact operation before approval | Can block the call and represent an approval requirement | Authenticated approval service/workflow, downstream authorization, action-bound approval record |
| Retry/replay of governance checks | Serializable enforcer state and repeatable decisions when policy/state are pinned | Idempotent PostgreSQL activity, event IDs, DB transaction, duplicate tool-effect handling |
| Tenant/user authorization | Can inspect relevant arguments as part of a procedural rule | Enforce identity and permissions in the API and downstream tool/service; do not rely on LLM-supplied identity |
| Prompt injection, arbitrary code, network access, tool internals | No direct protection | Restrict tools, credentials, egress, execution environment, and downstream permissions |
| Output quality, factuality, privacy, or legal review | Optional final-answer obligation checks and trace metrics | Dedicated output validation, data controls, and human review as required |

## Initial adapter decision record (2026-12-10)

**Decision:** separate the Dapr adapter (`strands-dapr`) from AgentLTL governance (`strands-governance`), with the application composing both. Keep each package independent of FastAPI. Use one project-owned Dapr Workflow per accepted turn and one activity for the entire Strands invocation. Use Strands' supported `SnapshotSessionManager` with direct RustFS S3 storage for session continuity. Put only S3 object keys in workflow input and output; store the prompt and final answer in S3. Attach AgentLTL through Strands' public tool hooks and use sequential tool execution.

**Reason:** separating the packages allows non-Dapr Strands applications to use governance and Dapr-backed applications to choose a different governance policy. The adapter uses supported Strands and Dapr APIs and avoids replacing Strands' ReAct loop with calls to private model/tool internals. It is the smallest useful integration that keeps the asynchronous workflow API and gives sessions an external snapshot store.

**Recovery contract:** Dapr records workflow lifecycle and the activity result reference. Strands snapshots after each message. The Dapr activity has no retry policy. A worker failure can fail the workflow after the model provider or a tool has acted; retrying a failed turn can repeat that action. RustFS snapshots restore conversation context, not the exact in-flight program counter. Tools must adopt a stable idempotency key or reconciliation before automatic retries are enabled. The prototype does not promise recovery of an in-flight turn or exactly-once model/tool calls.

**Operational constraints:** only one active turn per session should be allowed; the current prototype does not implement a distributed session lock. S3 turn request/result objects need a retention and cleanup policy. Workflow IDs are generated per request, and the S3 write plus Dapr scheduling is not one transaction; a scheduling error can leave an orphaned input object. Dapr workflow history has only object keys, but application logs, model-provider logs, and session snapshots have separate data-retention responsibilities.

**AgentLTL scope:** the hook integration is active, but the prototype has no configured constraint formulas and no application tools yet. Add policy formulas with the first tool set, pin the policy version, and persist a redacted audit before treating AgentLTL as an operational governance control. It does not replace tool authorization or downstream checks.

**Not decided:** whether to evolve this into a cycle-level workflow, whether to use PostgreSQL as a tool idempotency ledger, production workflow state/HA, and how token/A2UI events are delivered. These need recovery experiments with representative tools and session concurrency.

**Alternatives considered:**

1. Keep Diagrid's runner: rejected for the project-owned adapter because it bypasses Strands hook dispatch and catches activity exceptions into successful activity outputs.
2. Split every model and tool call into Dapr activities: deferred. The pinned Strands checkpoint API pauses at `after_model`/`after_tools`; it does not provide Dapr durability for individual tools inside a batch. A safe fine-grained adapter needs an explicit, versioned tool execution ledger/executor boundary.
3. Run Strands without Dapr: remains appropriate for simple synchronous chat turns, but the current portal flow is asynchronous and already exposes Dapr workflow status.

## Remaining integration options

1. **Strands + AgentLTL:** use `SnapshotSessionManager` plus RustFS S3 storage and gate every tool dispatch with `Enforcer`; verify runtime and post-run policy behavior before adding Dapr.
2. **One whole-agent Dapr activity:** simplest durable wrapper, but a worker crash can require rerunning the entire agent turn. This may add little over the baseline for long agent loops.
3. **Dapr workflow around explicit agent steps:** workflow owns deterministic control flow; model calls and tools are activities. This offers the clearest resume/retry boundaries but needs a supported Strands stepping/event interface or a small, version-pinned adapter. Persist the Strands snapshot separately in S3, and persist AgentLTL state/audit separately in PostgreSQL.

Do not select option 3 solely because it checkpoints more often. Compare duplicate model-call cost, tool idempotency, context/snapshot consistency, latency, governance decision replay, policy-version behavior, code/API coupling, and recovery after killing the API, worker, and Dapr sidecar at each boundary.

## Investigation plan and decision gates

1. **Establish Strands baseline:** pin the installed Strands version; inspect the supported Python session/storage APIs; test crashes before, during, and after a turn with RustFS; determine whether mid-turn messages/tool state restore safely.
2. **Write the failure contract:** define accepted-turn semantics, maximum duplicate model calls/cost, tool idempotency requirements, retry budget, session ordering, status retention, and expected behavior during provider/database/object-store outages.
3. **Prototype Dapr recovery:** compare whole-agent activity with model/tool activity boundaries on Dapr 1.19.3; force worker/process/sidecar restarts; inspect workflow history and test duplicate external actions.
4. **Validate storage:** test RustFS S3 API compatibility with Strands’ Python S3 backend, endpoint configuration, concurrent snapshot writes, backup/restore, and separate PostgreSQL app/workflow databases using PG19.
5. **Choose the chat event design:** test SSE reconnects and event ordering using Dapr Pub/Sub or a persisted event cursor; define how token deltas and A2UI/OpenUI events are represented.
6. **Prototype AgentLTL enforcement:** write representative policies for recipient validation, approval-before-send, and duplicate-send prevention; gate the actual Strands tool dispatcher; restart/retry at each decision/action boundary; verify audit records and post-run compliance.
7. **Publish the architecture decision:** choose Strands-only, Dapr for selected async workflows, or Dapr for all turns only if evidence supports it; then specify production HA, security, retention, and observability.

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
