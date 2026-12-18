# Support Desk Agent Example

A standalone demonstration of a React client, FastAPI/MCP API, Strands agent, Dapr Workflows, PostgreSQL, and S3-compatible session storage. The example models customer support tickets and task runs using only open-source components and standard interfaces.

The public API and MCP server run on port `8000`. The internal Strands worker runs on port `8002` behind Dapr service invocation. `clients/portal` is the React client. The separate `workflow` service currently provides a health endpoint and is not part of the agent execution path.

## Prerequisites

Install [uv 0.12.3 or newer](https://docs.astral.sh/uv/getting-started/installation/), Docker, [Kind](https://kind.sigs.k8s.io/), `kubectl`, Helm, the [Dapr CLI](https://docs.dapr.io/getting-started/install-dapr-cli/), and [Tilt](https://docs.tilt.dev/install.html). PyCharm 2026.1 or newer is needed for its **Attach to DAP** debugger configuration.

## Python formatting and typing

The workspace installs [Ruff](https://docs.astral.sh/ruff/) for formatting and linting, and pins [ty](https://docs.astral.sh/ty/) in `uv.lock` for type checking. `uv check` uses that locked ty version and prepares the project environment automatically. Zed is configured to format Python files with Ruff on save and show ty diagnostics while editing.

Run the full Python checks from the repository root:

```bash
./scripts/check-python.sh
```

Run the type checker directly with `uv check --all-packages`. Run Ruff directly with `uv run ruff format .` or `uv run ruff check`.

## Run in Kind with Tilt

Tilt builds the service images, loads them into Kind, deploys the Kubernetes manifests, forwards app, debugger, storage, and database ports, and syncs Python source changes into running containers. Uvicorn reloads when Tilt syncs changed files. It also installs RustFS and PostgreSQL for local development; both use persistent volumes from Kind's `standard` storage class and generated credentials stored only in Kubernetes Secrets.

### 1. Create or select the Kind cluster

The cluster definition is [`kind/cluster.yaml`](kind/cluster.yaml). The command below creates it only if it does not already exist, then selects its context:

```bash
if ! kind get clusters | grep -qx communication-agent; then
  kind create cluster --config kind/cluster.yaml
fi
kubectl config use-context kind-communication-agent
kubectl get nodes
```

Wait for the node to show `Ready` before continuing.

### 2. Install Dapr in this cluster

This installs the Dapr control plane and development components, including Redis and Zipkin, inside the selected Kind cluster. Run this once per cluster.

```bash
dapr init --kubernetes --dev --wait --timeout 600
kubectl get pods -n dapr-system
```

Wait until the Dapr control plane pods are `Running` and `Ready`.

### 3. Configure Dapr's workflow state store

Dapr workflows need a Redis component with actor state enabled. This copies Dapr's development Redis credential into the app namespace without printing it, then applies the state store component:

```bash
./scripts/dapr-components.sh
```

### 4. Connect the LocalDevelopment 1Password vault

The agent reads `OPENROUTER_API_KEY` from the `openrouter` Kubernetes Secret. The checked-in External Secrets manifests resolve the same field as `op://LocalDevelopment/openrouter/api-key`; the 1Password service-account token itself is never stored in Git. The setup installs External Secrets Operator and creates the `ClusterSecretStore` from [`k8s/secrets/cluster-secret-store.yaml`](k8s/secrets/cluster-secret-store.yaml).

```bash
./scripts/secrets.sh
```

On first setup, enter the 1Password service-account token for the `LocalDevelopment` vault when prompted. The prompt hides the token and the script stores it as a Kubernetes Secret in the Kind cluster. You can also set `OP_SERVICE_ACCOUNT_TOKEN` before running the script. It then waits for the `openrouter` Secret without displaying its value. If you skip the prompt, the script applies the manifests and you can rerun it after providing the token.

### 5. Start Tilt

```bash
./scripts/tilt up
```

The repo launcher sets Tilt's UI port to `10351`, so this project can run alongside other Tilt projects using the default `10350` port. You can override it by setting `TILT_PORT` before running the script. Tilt only allows the `kind-communication-agent` context, as configured in [`Tiltfile`](Tiltfile). On the first run it builds the service images and deploys the services. Keep Tilt running while developing; its UI shows build/deploy status and streams logs.

The standalone RustFS S3 service and PostgreSQL 19 database run independently of Dapr. Tilt forwards their ports to the host:

| Service | Local connection | In-cluster connection |
| --- | --- | --- |
| RustFS S3 API | `http://localhost:9000` | `http://rustfs-svc.communication-agent:9000` |
| RustFS console | `http://localhost:9001/rustfs/console/index.html` | `http://rustfs-svc.communication-agent:9001/rustfs/console/index.html` |
| PostgreSQL | `localhost:5432` | `postgres.communication-agent:5432` |

RustFS credentials and the PostgreSQL password are generated on first `tilt up` and kept in Kubernetes Secrets. To retrieve the RustFS console credentials locally:

```bash
kubectl get secret rustfs-credentials -n communication-agent \
  -o jsonpath='{.data.RUSTFS_ACCESS_KEY}' | base64 --decode; echo
kubectl get secret rustfs-credentials -n communication-agent \
  -o jsonpath='{.data.RUSTFS_SECRET_KEY}' | base64 --decode; echo
```

The database name and username are both `communication_agent`. Retrieve its generated password when configuring a local client:

```bash
kubectl get secret postgres-credentials -n communication-agent \
  -o jsonpath='{.data.POSTGRES_PASSWORD}' | base64 --decode; echo
```

The PostgreSQL data claim and RustFS data claim survive `tilt down` while the Kind cluster remains. Deleting the Kind cluster deletes this local development data.

Open `http://localhost:8000/health` to check the API. Support tickets are available under `/support/tickets`; use the React portal to list and submit tickets.

## OpenTelemetry logs and traces

The local Kind setup runs the standalone Aspire Dashboard as an OTLP receiver. Tilt forwards its UI to [`http://localhost:18888`](http://localhost:18888). The dashboard is configured for anonymous access because it is only exposed through this local development cluster's port forward; do not expose this configuration to an untrusted network.

The API and workflow FastAPI services export their application logs and HTTP traces to the dashboard. FastAPI instrumentation creates server spans, and the API's `requests` calls are traced as client spans. The agent runner uses its own pinned OpenTelemetry stack; Dapr sidecars export service invocation and workflow traces to the same OTLP/gRPC endpoint. Logs carry active trace and span IDs for correlation; ticket and workflow IDs should be included in relevant application events as those flows are implemented. Shared instrumentation lives in [`packages/telemetry`](packages/telemetry); set `OTEL_EXPORTER_OTLP_ENDPOINT` to enable it. `/health` spans are excluded to keep readiness probe traffic out of the trace list. The dashboard accepts OTLP/gRPC on port `4317` and OTLP/HTTP on port `4318` for other languages.

To inspect a request, open the dashboard and select **Structured Logs** or **Traces**, then send a message from the portal. The API's Dapr workflow and activity spans should appear in the trace view. If the API returns a 503, search Structured Logs for the matching workflow or OpenRouter error; exception details are included in the log record.

The Dapr tracing configuration is [`k8s/observability.yaml`](k8s/observability.yaml); it samples every trace for this development environment. Dapr sidecar console logs remain available with the `kubectl logs ... -c daprd` commands below; the dashboard receives the app's OTLP logs and Dapr's OTLP traces. Dashboard data is intended for local diagnosis and is not persisted across dashboard pod restarts. Reduce the sampling rate and configure access control before using this setup outside local development.

## FastAPI reload and PyCharm debugging

Tilt syncs changes under each service's `src` directory into its container. Uvicorn `--reload` restarts that service automatically. Changes to dependency files, the Dockerfile, or Tilt/Kubernetes configuration trigger a rebuild or redeploy instead.

Tilt forwards these ports to your machine:

| Service | HTTP | PyCharm debugger |
| --- | ---: | ---: |
| API | `localhost:8000` | `localhost:5678` |
| Agent app (`packages/api`) | `localhost:8002` | `localhost:5680` |
| Workflow | `localhost:8001` | `localhost:5679` |

In PyCharm, create a **Run | Edit Configurations | Attach to DAP** configuration for each service:

1. Set the remote address to `localhost` and the port to `5678` for API, `5679` for workflow, or `5680` for the agent app.
2. Add a path mapping from the local repository root to `/app` in the container.
3. Start the debugger configuration before sending the request that should hit a breakpoint.

Set breakpoints in `packages/api/src/api/app.py`, `packages/api/src/api/agent_app.py`, `packages/strands-dapr/src/strands_dapr/runtime.py`, `packages/strands-governance/src/strands_governance/agentltl_hooks.py`, or `packages/workflow/src/workflow/app.py`. Attach to the API debugger for the gateway and the agent-app debugger for the Strands runner, then send a message from the portal. PyCharm's [Attach to DAP](https://www.jetbrains.com/help/pycharm/run-debug-configuration-attach-to-dap.html) configuration connects to the `debugpy` server running with each FastAPI app. Map the local repository root to `/app`.

## Debugging with Tilt and Kubernetes

Tilt's UI shows each resource's status, build output, and application logs. You can also inspect the cluster directly:

```bash
kubectl get pods -n communication-agent -o wide
kubectl describe pods -n communication-agent
kubectl get events -n communication-agent --sort-by=.lastTimestamp
```

Each service pod contains the app and a Dapr sidecar. Read their logs separately:

```bash
kubectl logs -n communication-agent deployment/api -c api -f
kubectl logs -n communication-agent deployment/api -c daprd -f
kubectl logs -n communication-agent deployment/workflow -c workflow -f
kubectl logs -n communication-agent deployment/workflow -c daprd -f
```

After calling the API, the API pod starts a Dapr workflow and its status endpoint returns the final reply when complete. If a pod is not ready, check the pod events and `daprd` logs for sidecar startup or invocation errors. For OpenRouter authentication or model errors, inspect API logs; never print or paste the Secret value.

## Stop the development environment

Stop Tilt and remove the app resources while keeping the Kind cluster:

```bash
./scripts/tilt down
```

Delete the Kind cluster and everything installed in it:

```bash
kind delete cluster --name communication-agent
```

## Local development without Kind

For a local-only run, install project dependencies and start both apps with local Dapr sidecars:

```bash
uv sync --all-packages
dapr run --run-file dapr.yaml --resources-path ./dapr/resources
```

The local Dapr resources path avoids loading unrelated components from `~/.dapr/components`.

## React portal

The React client runs separately from Tilt and proxies browser API requests to the FastAPI service on `localhost:8000`:

```bash
cd clients/portal
npm install
npm run dev
```

Open the Vite URL, usually `http://localhost:5173`. Set `VITE_API_PROXY_TARGET` in `clients/portal/.env.local` if FastAPI is listening elsewhere. The chat runner selector defaults to the PostgreSQL process manager; choose Dapr Workflow to exercise the alternate adapter. The portal polls the selected adapter's status endpoint for the final answer; it does not stream model token deltas. See [`clients/portal/README.md`](clients/portal/README.md) for the API contract.

## Tests

Run the fast unit suite with:

```bash
uv run pytest -q
```

The unit suite covers API mutation idempotency and the PostgreSQL process
manager's transitions, retries, and projection rebuild. The Docker suite uses
Testcontainers with PostgreSQL and a stub model API. It compares the poller and
PgQue dispatch paths across worker kills during a model call and after model
return but before commit. PgQue cases also pause its ticker or retry
maintenance and submit a burst that shares a queue batch:

```bash
RUN_DOCKER_TESTS=1 uv run pytest -q -m docker
```

## Architecture of the example

This repository is a standalone support-desk example built with FastAPI, Strands, Dapr, PostgreSQL, MCP, and S3-compatible storage interfaces.

- `packages/domain` owns support-ticket ORM models, ticket state transitions, task-run records, and append-only audit events.
- `packages/api` is the public API and the MCP server. The React client uses HTTP; the Strands agent uses the same API through MCP. Agent mutations do not access PostgreSQL directly.
- `packages/strands-dapr` schedules and observes Dapr workflows. Workflow history owns execution status; PostgreSQL owns the application task-run record. The default portal route `/chat` uses this adapter.
- `packages/strands-postgres` provides the alternative event-sourced process manager with leases, retries, and projection rebuild from `agent_process_events`. `/chat/process-manager` runs the support assistant with this adapter; `/dev/chaos/process-manager/tasks` exercises a multi-step read-only workflow. The Kind agent uses PgQue 0.3.0-rc.2 partitioned dispatch with four worker threads and sixteen fixed hash slots. Set `PROCESS_MANAGER_DISPATCH=poll` to compare it with `SKIP LOCKED` polling.
- `packages/strands-integration` contains reusable Strands helpers, including checkpoint and immutable session-archive support. Archives can use local files or S3-compatible storage such as RustFS.
- `packages/strands-governance` integrates AgentLTL at Strands tool-dispatch hooks. It is a separate concern from workflow durability.

Every ticket mutation accepts an explicit `Idempotency-Key` in its API/MCP signature. The Strands tool adapter creates a stable key from the task-run ID and Strands tool-use ID, then passes it through MCP. PostgreSQL stores the key, request fingerprint, and original response in the same transaction as the ticket change. Repeating the same key and request returns the saved response; reusing it for a different request returns HTTP 409. This key-generation strategy is an example for checkpoint replay; production callers should choose and persist a key that represents their intended business effect.

The Dapr and PostgreSQL adapters remain available for comparison. The Dapr adapter still runs one activity per complete Strands turn. The PostgreSQL support-assistant handler does the same in one process transition, while the read-only triage example commits four separate transitions. In both designs, a crash before the active boundary is committed can repeat the in-flight model work. The PostgreSQL process manager can dispatch with its `SKIP LOCKED` poller or PgQue. The process tables own agent state, event history, retries, and recovery; PgQue stores keyed process-ID wakeups and manages dispatch slots and backlog. PgQue slot leases are released before Strands runs, so long LLM calls do not hold queue slots. The process-row lease and event sequence serialize steps for one process. PgQue 0.3.0-rc.2 is a prerelease experiment; its stable SQL is still 0.2.2. The checkpoint primitives are present as a reusable package, but are not yet connected to a Dapr model/tool boundary loop. Compare the tradeoffs in [the process-manager design](docs/architecture/strands-postgres-process-manager.md) and [durability test plan](docs/architecture/strands-durability-chaos-test-plan.md).

AgentLTL remains an experimental tool-dispatch adapter: the default policy set is empty and its trace is scoped to one invocation. It is not the future Myn governance service, which is also a prototype and is not ready to enforce production policy or approvals. Persisted decisions, permits, and application-specific constraints remain to be designed and tested. For interactive token streaming and structured UI components, add an SSE task-run event feed and render declarative [A2UI protocol messages](https://github.com/a2ui-project/a2ui/blob/main/specification/v1_0/docs/a2ui_protocol.md) through a trusted React component catalog.

See [Strands and Dapr resilience](docs/architecture/strands-dapr-resilience.md) and the [durability failure matrix](docs/architecture/strands-durability-chaos-test-plan.md) for the decision record and remaining failure scenarios.

The model defaults to `openai/gpt-4o-mini` through OpenRouter and can be changed with `OPENROUTER_MODEL_ID` in the API Deployment. The Strands OpenAI provider uses `https://openrouter.ai/api/v1` as its base URL. See the [Strands OpenAI provider guide](https://strandsagents.com/docs/user-guide/sdk/model-providers/openai/index) and [OpenRouter model endpoint](https://openrouter.ai/openai/gpt-4o-mini).
