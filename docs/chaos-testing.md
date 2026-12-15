# Compare agent recovery paths

This example keeps two execution options available:

- Dapr Workflow, started by `POST /dev/chaos/tasks`. Four read-only Strands calls run as separate workflow activities, and Dapr records activity results.
- The PostgreSQL process manager, started by `POST /dev/chaos/process-manager/tasks`. Four read-only Strands handlers commit separate process transitions to `agent_process_events`.

Both test endpoints are enabled in the local Kind manifest. They require Tilt, PostgreSQL, RustFS, and an OpenRouter key. Each reads an open support ticket and does not call mutation tools.

## Start a Dapr run

Choose an open ticket:

```bash
curl -sS 'http://localhost:8000/support/tickets?status=open' | jq
```

Start the Dapr workflow, with an optional delay before each model request and after each response:

```bash
curl -sS -X POST http://localhost:8000/dev/chaos/tasks \
  -H 'content-type: application/json' \
  -d '{"ticketId":"<open-ticket-id>","delaySeconds":10,"postModelDelaySeconds":0}' | jq
```

Poll the returned workflow ID:

```bash
curl -sS http://localhost:8000/dev/chaos/tasks/<workflow-id> | jq
```

## Start a PostgreSQL process-manager run

Use a new idempotency key for each intended run. Reuse that key if retrying the same submission:

```bash
curl -sS -X POST http://localhost:8000/dev/chaos/process-manager/tasks \
  -H 'content-type: application/json' \
  -H 'Idempotency-Key: triage-demo-001' \
  -d '{"ticketId":"<open-ticket-id>","sessionId":"triage-demo","faultStep":1,"delaySeconds":10,"postModelDelaySeconds":30}' | jq
```

Poll `/agent-processes/<process-id>` and `/agent-processes/<process-id>/events`. The `postModelDelaySeconds` pause makes the ambiguous window visible: the model has returned but the transition has not committed yet.

## Kill and compare

Wait for the chosen runner to reach its delay, then delete the agent pod:

```bash
AGENT_POD=$(kubectl get pods -n communication-agent -l app=agent -o jsonpath='{.items[0].metadata.name}')
kubectl delete pod -n communication-agent "$AGENT_POD" --grace-period=0 --force --wait=false
kubectl get pods -n communication-agent -l app=agent -w
```

For Dapr, poll the same workflow ID. Completed activity results remain recorded; the activity running at the crash can be retried and its model call may repeat. For PostgreSQL, poll the same process and its events. The uncommitted handler can repeat after its lease expires; committed prior transitions should remain and the projection can be rebuilt from the event stream.

Inspect logs with:

```bash
kubectl logs -n communication-agent deploy/agent -c agent --previous
kubectl logs -n communication-agent deploy/agent -c daprd --since=10m
```

The process-manager comparison and its current limitations are described in [the adapter guide](architecture/strands-postgres-process-manager.md). The broader failure matrix is in [the durability plan](architecture/strands-durability-chaos-test-plan.md).
