# Communication Agent

This repo has two Python workspace packages with three FastAPI apps, plus a React portal:

- `api` listens on port `8000` and serves the React client API.
- `api.agent_app` listens on port `8002` and exposes the internal agent API. Dapr workflow execution and Strands governance live in separate workspace packages: [`strands-dapr`](packages/strands-dapr) and [`strands-governance`](packages/strands-governance).
- `workflow` listens on port `8001` and is the home for support-ticket business workflows. It currently exposes a health endpoint while that workflow is being designed.
- `clients/portal` is the React client for the planned agent conversation flow.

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

Open the Vite URL, usually `http://localhost:5173`. Set `VITE_API_PROXY_TARGET` in `clients/portal/.env.local` if FastAPI is listening elsewhere. `POST /chat` returns a workflow ID immediately, and the client polls `GET /workflows/{workflowId}` until the durable workflow completes. The runner reports lifecycle status and the final answer; it does not stream model token deltas. See [`clients/portal/README.md`](clients/portal/README.md) for the API contract.

## Tests

Run the fast unit suite with:

```bash
uv run pytest -q
```

The Docker integration suite uses Testcontainers to start PostgreSQL 19 and a
worker container. It sends Strands model requests to a local OpenAI-compatible
stub, so it needs no OpenRouter key. The test pauses the stub at a chosen point,
force-kills the worker container, starts a replacement, and verifies recovery
and the committed event history. Docker must be running:

```bash
RUN_DOCKER_TESTS=1 uv run pytest -q -m docker
```

The integration suite currently covers a kill while the model request is
blocked and a kill after the model returns but before PostgreSQL commits the
step. See [`tests/test_strands_postgres_docker.py`](tests/test_strands_postgres_docker.py).

## Strands and Dapr Workflow experiment

The ongoing architecture investigation is documented in [Strands and Dapr resilience](docs/architecture/strands-dapr-resilience.md). It covers Strands session recovery, Dapr workflow failure boundaries, and AgentLTL enforcement at tool dispatch, with scenarios and prototype decision gates.

The PostgreSQL-backed Strands process manager is documented in [Strands PostgreSQL process manager](docs/architecture/strands-postgres-process-manager.md). It is an alternate adapter using `agent_processes` as the process stream and `agent_process_events` as the append-only event log; use `POST /chat/process-manager` to compare it with the existing Dapr Workflow path.

The local multi-step workflow crash experiment is documented in [Agent workflow crash experiment](docs/chaos-testing.md). It runs read-only, delayed ticket-analysis activities and exposes per-step progress for observing worker restarts and Dapr workflow replay. The PostgreSQL equivalent starts at `POST /dev/chaos/process-manager/tasks` and is described in the process manager guide.

The PostgreSQL adapter’s multi-step support-triage run is gated by `ENABLE_CHAOS_TESTS` and starts at `POST /dev/chaos/process-manager/tasks`; its four Strands calls commit as separate process events.

The broader failure matrix comparing Strands, Dapr Workflow, and the PostgreSQL process manager is in the [Strands durability chaos-test plan](docs/architecture/strands-durability-chaos-test-plan.md). It covers execution checkpoints, model/tool retry windows, leases, idempotency, storage failures, session growth, and deployment compatibility.

The HTTP apps are in [`packages/api`](packages/api). Dapr workflow execution and RustFS-backed Strands snapshots live in [`strands-dapr`](packages/strands-dapr); AgentLTL's Strands hooks live in [`strands-governance`](packages/strands-governance). The API app composes both. The Dapr adapter uses one activity per complete agent turn, not a step-resumable execution engine.

The HTTP API writes the turn request to RustFS, schedules a workflow with the object key, and returns promptly; the portal polls status for the final answer. Workflow history contains object keys and lifecycle data; Strands owns conversation snapshots in a separate RustFS prefix, and the final answer is stored in RustFS. The activity has no automatic retry policy. A worker failure can fail the turn after an external tool has already acted, so retrying a failed turn may repeat that effect unless the tool itself uses an idempotency key or reconciliation. The session snapshot does not make an in-flight model call or tool call exactly-once. Current progress is workflow lifecycle status rather than live token deltas. For interactive chat, add an SSE event feed for live text and structured UI updates; for generated UI, use standard [A2UI protocol messages](https://github.com/a2ui-project/a2ui/blob/main/specification/v1_0/docs/a2ui_protocol.md) as declarative data rendered through a trusted React component catalog.

The model defaults to `openai/gpt-4o-mini` through OpenRouter and can be changed with `OPENROUTER_MODEL_ID` in the API Deployment. The Strands OpenAI provider uses `https://openrouter.ai/api/v1` as its base URL. See the [Strands OpenAI provider guide](https://strandsagents.com/docs/user-guide/sdk/model-providers/openai/index) and [OpenRouter model endpoint](https://openrouter.ai/openai/gpt-4o-mini).
