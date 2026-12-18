# Strands durability and failure test plan

## Purpose

Establish what survives failures in Strands itself, then compare Dapr Workflow
with the PostgreSQL event-sourced process manager using both its built-in poller
and PgQue dispatch. These remain viable options; the aim is to validate
observable recovery properties and make the tradeoffs explicit, not to
reproduce Diagrid’s product or treat its marketing claims as guarantees for
open-source Dapr.

This plan assumes every mutating API has an idempotency mechanism. The suite
still verifies that retries use the same operation key and that the API returns
the recorded result without applying the mutation twice.

## Claims to test

Diagrid’s Strands production page says message/session persistence does not
restore an exact execution path; it also claims that failed graph work resets,
only HTTP 429 receives built-in retries, and Strands lacks a supervisor/lease
for long-running work. Its proposed integration models tool execution as
durable workflow activities and resumes at completed activity boundaries. Those
are hypotheses for our pinned Strands version and our adapters, not assumptions.
The page also makes managed-platform claims about cross-region failover,
security, and coordination; those need a separate production environment and
are outside the Kind experiment. [Diagrid claims](https://www.diagrid.io/solutions/aws-strands-production),
[Strands extension guide](https://github.com/diagridio/python-ai/blob/main/diagrid/agent/strands/README.md),
[Dapr Workflow concepts](https://docs.dapr.io/developing-applications/building-blocks/workflow/workflow-features-concepts/)

| Claim or risk | Experiment question | Evidence that answers it |
| --- | --- | --- |
| Session restore is not execution resume | After restart, does Strands continue at the pending operation, rerun the whole turn, skip work, or diverge? | Ordered model-call IDs, tool-call IDs, Strands session snapshots, process/workflow events |
| Completed graph work may be lost | If a graph node finishes and a later node fails, which nodes execute again? | Per-node start/end records and counts; only run if we adopt Strands Graph |
| Retry coverage is limited | Which provider, tool, storage, and network errors retry, and under what budget? | Fault type, attempt count, final status, delay, model/tool call count |
| No supervisor/lease | Does work get noticed and reclaimed after a worker disappears? Can two workers execute it concurrently? | Lease/heartbeat history, worker identity, recovery time, duplicate execution count |
| Durable activity boundaries | Are already committed steps skipped while the interrupted step is repeated? | Dapr history or PostgreSQL event sequence compared with handler invocation counts |
| Session size grows | How do save/load latency and memory change as conversation history grows? | p50/p95 latency, bytes, memory and error rate by message count |
| Session storage may race | What happens when two turns write the same session concurrently or a write is interrupted? | Snapshot sequence/checksum, conflicting writes, recovered conversation ordering |

## Comparison modes

Run the same task and injected failure against these modes. Record the
checkpoint granularity in every result.

1. **Strands baseline:** run a Strands turn with its supported RustFS-backed
   session manager, but no durable orchestrator. This establishes its own retry
   and session-recovery behavior.
2. **Current Dapr adapter:** one workflow activity wraps the complete Strands
   turn. Its durable checkpoint is the activity result recorded by Dapr; a
   crash inside the turn can repeat the whole turn.
3. **PostgreSQL process manager:** the support assistant runs one whole turn
   per process transition; the support-ticket triage handler commits four
   separate read-only transitions. Its stream head and append-only event log
   are application-owned and can rebuild the process projection.
4. **PostgreSQL + PgQue dispatch:** the same process/event tables and lease
   protocol, with PgQue delivering process IDs instead of the `SKIP LOCKED`
   poller. Submission and queue publication, and process claim and queue ack,
   are each one database transaction. PgQue 0.3.0-rc.2 routes by process ID to
   fixed leased slots. Four worker threads can run separate Strands handlers;
   each slot is released before long model work. A Docker test holds one
   handler open and verifies a second process can start concurrently. This is
   only a local behavior check, not a throughput or scalability benchmark.
5. **Stepwise Dapr target:** one model/tool boundary per Dapr activity, with a
   persisted Strands checkpoint and session archive. This remains a future
   implementation; compare it with the working PostgreSQL multi-step triage
   path when deciding whether Dapr adds enough value.

The current code has different retry defaults that must be recorded in reports:
the normal Dapr whole-turn workflow has no activity retry policy; the Dapr
read-only chaos workflow retries its activities up to three attempts; and the
PostgreSQL manager retries handler failures up to five attempts with backoff.
The PgQue variant uses the same process attempt budget and uses PgQue's retry
queue to delay wakeups until the process backoff expires. Its ticker and retry
maintenance currently run in the agent worker. The process manager retries all
handler exceptions alike. Do not retry an unknown tool mutation without an
API-owned key.

Keep the task read-only for the primary matrix. Add one controlled ticket
submission/amendment phase only after idempotency instrumentation is available.
Use a scripted fake model for deterministic call counting, then repeat selected
cases with OpenRouter to measure real provider behavior and cost.

## Workload and instrumentation

Use one four-step support-ticket triage process:

1. classify the issue;
2. identify missing information and relevant ticket facts;
3. recommend a safe next action;
4. draft a response for human review.

Each step receives the prior committed state and returns a structured result.
It must not claim the ticket changed. Store prompts and long transcripts in
RustFS; keep only bounded process state, references, and event metadata in
PostgreSQL/Dapr workflow history.

Attach a `run_id`, adapter name, session ID, step number, attempt, worker/pod
identity, model request ID, tool operation key, and correlation/trace ID to
logs and events. Capture:

- Dapr workflow history and runtime status for the Dapr mode;
- `agent_task_runs` plus the ordered `agent_task_run_events` stream for application state;
- model request/response IDs and counts, without logging credentials or full
  sensitive prompts;
- API idempotency key, operation hash, resource ID, and whether the API applied
  or replayed the operation;
- RustFS object key, version/checksum, write result, and session load/save time;
- traces/logs showing when the fault was injected and when recovery completed.

Inject faults with named hooks in the harness where possible. Use forced pod
deletion for actual process/sidecar loss. Do not rely only on an HTTP exception:
the tests must include abrupt termination between external effects and durable
commits.

## Failure matrix

For every scenario, run it against the applicable comparison modes, save the
same evidence bundle, and repeat at least three times to catch races.

| ID | Failure point | Injection | Expected behavior / pass condition |
| --- | --- | --- | --- |
| A1 | Before durable acceptance | Stop API before the process/workflow is stored | Request is not reported accepted; retry with the same client idempotency key creates one run |
| A2 | Commit succeeds, response is lost | Drop the API response after durable enqueue | Retrying the same key returns the same run ID; no second process or workflow |
| W1 | Before a step starts | Kill the worker after the prior transition committed | Prior steps remain committed; the next step runs once after recovery |
| W2 | During model request | Kill worker or sever provider connection while request is in flight | Current step may be called again; no later step is marked complete early |
| W3 | Model returned, before durable step commit | Pause at the hook, then force-delete the worker pod | Current model call may repeat; already committed earlier steps do not repeat |
| W4 | After step commit, before next step | Kill after DB event commit or Dapr activity acknowledgement | Recovery continues at the next step; committed step result is not regenerated |
| W5 | After final commit, before caller sees completion | Drop the status/result response | Polling by run ID returns the committed result; it does not execute the turn again |
| T1 | Tool changed the ticket, result not committed to agent process | Let the API commit, then kill the worker before its transition is committed | Retry uses the same API idempotency key; exactly one ticket version change and the original response is returned |
| T2 | Same key with different mutation payload | Change payload while reusing an operation key | API rejects the conflict; no second mutation |
| R1 | Model returns 429 | Inject a deterministic 429, then recovery | Retry count/backoff matches configured policy; bounded attempts eventually complete or fail clearly |
| R2 | Model timeout, 5xx, connection reset | Inject each failure separately | Retry only transient failures within budget; permanent/auth/input failures terminate without a hot retry loop |
| R3 | Tool API 5xx/timeout/409 | Inject before and after API commit | Retry is safe after-commit; conflict is surfaced as a business result, not retried forever |
| R4 | RustFS unavailable during session read/write | Deny or interrupt S3 access | Process does not report success without its required session/result write; recovery behavior and terminal error are visible |
| S1 | Workflow state store / PostgreSQL outage | Restart or temporarily isolate the backing store | No false completion; state becomes queryable again after recovery; worker does not corrupt sequence or duplicate mutation |
| L1 | Worker lost without graceful shutdown | Force-delete pod during a step | Dapr resumes from persisted history; PostgreSQL reclaims after lease expiry; recovery time is within the declared bound |
| L2 | Slow worker/heartbeat pause and lease expiry | Pause one worker beyond lease while another is active | Lease/fencing prevents a stale worker from committing over the new owner; duplicate external calls remain idempotent |
| C1 | Two workers claim work concurrently | Scale agent workers/pods and enqueue many runs | Each run has one active lease/owner at a time; no event sequence collision or missing transition |
| C2 | Two turns target the same Strands session | Submit concurrent turns with the same session ID | Ordering is explicit: serialize/reject/queue, or prove safe concurrency; no lost or interleaved conversation snapshot |
| V1 | Restart with pending old-version process | Change handler/event code while a process is pending | Old event payloads are read or migrated; incompatible versions fail visibly and are recoverable |
| V2 | Rebuild PostgreSQL stream projection | Corrupt a copy of a stream row, then rebuild from events | State/version/status match the committed stream; an in-flight lease is treated as interrupted and can repeat its current step |
| Q1 | Process row/event commit succeeds but PgQue publish or caller response is lost | Interrupt the request around commit, then retry with the same idempotency key | Process creation and wakeup are atomic; retry returns one process ID and does not strand accepted work |
| Q2 | PgQue batch is acknowledged with the process lease claim, then worker dies before handler starts | Kill immediately after the claim transaction commits | The lease scanner emits one recovery wakeup; the replacement claims the process after lease expiry |
| Q3 | PgQue ticker stops while work is enqueued | Pause ticker calls, submit work, then restore ticking | Work remains pending and becomes visible after ticking resumes; no false completion is reported |
| Q4 | Retry or rotation maintenance stops after a failed step | Pause `maint_retry_events`, inject a retryable handler failure, then restore maintenance | Process history shows the retry; the delayed wakeup is eventually delivered or reaches a visible dead-letter state, never silent completion |
| Q5 | Several process messages land in one PgQue batch | Submit a burst of runs with the single-worker prototype | Every ready process is eventually claimed once per attempt; batch re-publication does not lose or starve later messages |

For **Strands Graph**, add a separate conditional case: have node A commit a
visible marker, node B fail, then restart. Count whether A repeats and whether
its result remains available. Do not extrapolate this result to the current
agent, which does not use Strands Graph.

## Session growth and concurrency benchmark

Use generated, non-sensitive conversation messages at 1, 10, 50, 100, 500, and
1,000 messages. At each size, measure session load, append/save, memory, object
size, and restart load time. Run a separate concurrent-writer test for the same
session ID and verify ordering/checksum after restart. Test the actual
`SnapshotSessionManager` plus RustFS implementation; a claim about
`FileSessionManager` does not establish behavior for this storage backend.

Report raw measurements and environment rather than adopting the marketing
page’s 500-message latency/memory numbers as expected results. Set project
budgets only after measuring the pinned Strands version and local storage.

## Recovery invariants and pass criteria

1. An accepted run is never silently lost. It reaches completed, failed, or an
   explicit recoverable state and can be queried by its stable ID.
2. For a stepwise adapter, all transitions committed before the crash remain
   visible and are not re-executed. Only the in-flight/uncommitted transition
   may repeat.
3. Provider calls are **at least once** around a crash window, not exactly once.
   Record and bound duplicates; do not claim they are prevented.
4. With idempotent APIs enabled, a retried mutation has one durable business
   effect and returns its original result. Verify database row/version counts,
   not just the agent’s final prose.
5. PostgreSQL event sequence is contiguous per process. Rebuilding the process
   projection yields the same committed state and metadata as the live row.
6. No process remains `running` beyond lease expiry plus the configured
   detection/retry interval after its worker disappears.
7. Retry attempts, delay, and terminal failure respect the configured budget;
   permanent failures do not spin indefinitely.
8. A result returned to the client is backed by a committed final event or
   workflow completion record.

Record duplicate model calls, duplicate tool deliveries, time-to-detect,
time-to-resume, time-to-complete, failed runs, state-store errors, and p50/p95
latency. Compare those measurements across adapters; do not collapse them into
a single “durable” pass/fail label.

## Run order

1. **Baseline:** pin Strands, Dapr, SDK, database, and adapter versions; run the
   four-step task without faults; validate event/tracing correlation and final
   state.
2. **Single-worker crash boundaries:** W1–W5 on Strands baseline, current
   whole-turn Dapr, PostgreSQL polling, PostgreSQL + PgQue, then both stepwise
   prototypes. Include Q1–Q5 for PgQue.
3. **Side effects and retries:** T1–T2 and R1–R4 with idempotency-key receipts
   and API/database assertions.
4. **Worker coordination:** L1–L2 and C1–C2 at one and then multiple replicas.
5. **State and upgrades:** R4, S1, V1–V2, then the session growth benchmark.
6. **Review results:** publish a run report with injected failure, expected and
   observed resume point, duplicate calls, durable records, and adapter
   limitations. Use the evidence to decide which adapter should own which
   workflow.

## Explicitly outside the Kind proof

Kind can test pod/worker failure, local store outages, and multi-replica
coordination. It cannot substantiate multi-region failover, production-grade
identity/mTLS, managed-service availability, or cross-region recovery. Those
need a separate deployment and recovery exercise. Dapr Workflow provides
orchestration primitives such as activity retries, durable timers, and external
events, but the application must still choose the retry policy and make
side-effects safe. See [Dapr Workflow features](https://docs.dapr.io/developing-applications/building-blocks/workflow/workflow-features-concepts/).

## References

- [Diagrid: Take AWS Strands Agents to Production](https://www.diagrid.io/solutions/aws-strands-production)
- [Diagrid Python AI: Strands extension guide](https://github.com/diagridio/python-ai/blob/main/diagrid/agent/strands/README.md)
- [Diagrid Python AI: durable Strands agent implementation](https://github.com/diagridio/python-ai/blob/main/diagrid/agent/strands/durable_agent.py)
- [Dapr Workflow features and concepts](https://docs.dapr.io/developing-applications/building-blocks/workflow/workflow-features-concepts/)
- [Current Dapr crash experiment](../chaos-testing.md)
