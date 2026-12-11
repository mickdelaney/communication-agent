# Agent workflow crash experiment

This local-only experiment runs four Strands analysis steps as separate Dapr Workflow activities. Each step waits for a configurable delay, calls OpenRouter, writes its result to RustFS, then records an acknowledged checkpoint. A second optional delay can hold the activity after the model returns but before its result is written, making the duplicate-model-call window observable. The test is read-only: it does not amend, cancel, or send anything for the ticket. The Kind API enables `POST /dev/chaos/tasks`; the route is disabled by default when `ENABLE_CHAOS_TESTS` is unset.

The Dapr workflow history is authoritative for which activity results were committed. RustFS holds the ticket input, step results, and a small progress document that shows the active step and retries. A model call interrupted before Dapr records the activity result can be billed again. This test uses no mutating tools, so replaying the activity cannot duplicate a ticket change or customer notification.

## Start a slow triage task

Make sure Tilt is running and the portal/API are ready. Choose an open ticket:

```bash
curl -s http://localhost:8000/support/tickets?status=open | jq
```

Start the four-step run with a 30-second pause at the start of each activity. Replace the ticket ID with one from the previous response:

```bash
curl -sS -X POST http://localhost:8000/dev/chaos/tasks \
  -H 'content-type: application/json' \
  -d '{"ticketId":"<ticket-id>","delaySeconds":30}' | jq
```

Save the returned `workflowId`, then watch its progress:

```bash
curl -sS http://localhost:8000/dev/chaos/tasks/<workflow-id> | jq
```

The response includes the Dapr workflow status and RustFS progress fields: `current_step`, `current_attempt`, `current_phase`, `completed_steps`, and `model_returned_attempts` (a map from step number to model-call attempts).

## Crash the agent during a step

Wait until `current_step` is `2` (or another step), `current_phase` is `delaying_before_model`, and `current_attempt` is `1`. The delay leaves time to terminate the agent pod while its activity is in flight. In another terminal, force-delete the pod:

```bash
AGENT_POD=$(kubectl get pods -n communication-agent -l app=agent -o jsonpath='{.items[0].metadata.name}')
kubectl delete pod -n communication-agent "$AGENT_POD" --grace-period=0 --force --wait=false
```

This removes both the Python worker and its Dapr sidecar. Kubernetes creates a replacement pod; the Redis workflow state store and RustFS progress data remain outside that pod. Watch the replacement become ready:

```bash
kubectl get pods -n communication-agent -l app=agent -w
```

After the agent is ready, poll the same workflow ID again:

```bash
curl -sS http://localhost:8000/dev/chaos/tasks/<workflow-id> | jq
```

Expected recovery behavior:

- Activities whose results Dapr recorded should remain in `completed_steps` and should not make another model call during workflow replay.
- The activity that was running at the crash may be attempted again. Its attempt number should increase; because its model result was not durably acknowledged, that call may be repeated and billed again.
- Later steps should run once the retried step succeeds, and the workflow should finish with `status: completed`.
- If the workflow becomes `failed`, inspect both agent and Dapr sidecar logs before retrying. Keep the workflow ID and progress response so we can identify the last durable boundary.

```bash
kubectl logs -n communication-agent deploy/agent -c agent --previous
kubectl logs -n communication-agent deploy/agent -c daprd --since=10m
```

## Crash after the model returns

This second run targets the ambiguous point after OpenRouter returned a response but before Dapr recorded the activity result. Use a short pre-model delay and a 30-second post-model delay:

```bash
curl -sS -X POST http://localhost:8000/dev/chaos/tasks \
  -H 'content-type: application/json' \
  -d '{"ticketId":"<ticket-id>","delaySeconds":5,"postModelDelaySeconds":30}' | jq
```

Wait until the response shows `current_phase: "model_returned_before_checkpoint"`, then force-delete the agent pod using the command above. After the replacement is ready, poll the same workflow ID. The activity should be retried, so `current_attempt` should increase and the attempt list for the current step should show both model responses, for example `"1": [1, 2]`. Once the activity result is stored in workflow history, replay should skip that step and continue with the next one. This deliberately demonstrates that an LLM call may be repeated even while completed workflow activities are retained.

Observed on 10 December 2026 with this Kind cluster, Dapr 1.19.3, the Python Dapr SDK 1.19.0, Strands 1.69.0, and the Redis workflow state store:

- In the pre-model crash, step 1 remained complete. The in-flight step 2 resumed as attempt 2, then steps 2–4 completed. The ticket remained open at version 1.
- In the post-model crash, step 1 had returned a model result but had not returned its activity result to Dapr. After pod replacement it ran again as attempt 2; `model_returned_attempts` recorded `"1": [1, 2]`. Steps 1–4 then completed, and the ticket remained open at version 1.

These runs confirm that Dapr replays the in-flight activity while retaining results from completed activities. They also confirm that the provider call can repeat if the worker dies after the response arrives but before the activity result is committed to workflow history.

## What this means for the real agent

- Keep model-only analysis steps read-only. Dapr can retry them; duplicate provider calls are possible and should be bounded by timeouts and retry limits.
- Do not assume a Strands S3 snapshot or a RustFS result object is a Dapr checkpoint. The activity result becomes a workflow checkpoint only after the activity returns and Dapr records it.
- Do not automatically retry the current whole-agent activity when its tools can amend or cancel tickets. Put a stable idempotency key on each mutating API operation and persist the first result in PostgreSQL, or move the mutation to its own idempotent activity. A retry must return the recorded result without repeating the change.
- Keep active workflow input, activity payloads, and progress-object schemas compatible during Tilt reloads and deployments. One experiment run overlapped a progress schema change; the old list-shaped progress value caused an activity error until the reader was made backward-compatible. The retry recovered, while the progress endpoint retained its checkpoint fields and worker logs showed the transient activity error.

The chaos endpoint is for this Kind development environment and is gated by `ENABLE_CHAOS_TESTS`. Remove or disable it when the experiment is complete.

The test run writes objects under `agent-sessions/chaos-runs/<workflow-id>/`. Remove those objects from RustFS after inspecting them if the local bucket needs cleanup.
