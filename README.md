# Communication Agent

This repo contains two FastAPI services:

- `api` listens on port `8000` and invokes the workflow service through Dapr.
- `workflow` listens on port `8001` and receives `/payload` requests.

## Prerequisites

Install Docker, [Kind](https://kind.sigs.k8s.io/), `kubectl`, the [Dapr CLI](https://docs.dapr.io/getting-started/install-dapr-cli/), and [Tilt](https://docs.tilt.dev/install.html). PyCharm 2026.1 or newer is needed for its **Attach to DAP** debugger configuration.

## Run in Kind with Tilt

Tilt builds the service images, loads them into Kind, deploys the Kubernetes manifests, forwards app and debugger ports, and syncs Python source changes into running containers. Uvicorn reloads when Tilt syncs changed files.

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

### 3. Start Tilt

```bash
./scripts/tilt up
```

The repo launcher sets Tilt's UI port to `10351`, so this project can run alongside other Tilt projects using the default `10350` port. You can override it by setting `TILT_PORT` before running the script. Tilt only allows the `kind-communication-agent` context, as configured in [`Tiltfile`](Tiltfile). On the first run it builds both images and deploys the services. Keep Tilt running while developing; its UI shows build/deploy status and streams logs.

Open `http://localhost:8000/health` to check the API, then `http://localhost:8000/` to send a payload. The `/` response contains an `orderId`.

## OpenTelemetry logs and traces

The local Kind setup runs the standalone Aspire Dashboard as an OTLP receiver. Tilt forwards its UI to [`http://localhost:18888`](http://localhost:18888). The dashboard is configured for anonymous access because it is only exposed through this local development cluster's port forward; do not expose this configuration to an untrusted network.

Both FastAPI services export their Python application logs and HTTP traces to the dashboard. FastAPI instrumentation creates server spans, and the API's `requests` calls are traced as client spans. Dapr sidecars export their service invocation traces to the same OTLP/gRPC endpoint. Python logs include `order_id` as a searchable field and carry the active trace and span IDs for correlation. The shared instrumentation lives in [`packages/telemetry`](packages/telemetry); set `OTEL_EXPORTER_OTLP_ENDPOINT` to enable it. `/health` spans are excluded to keep readiness probe traffic out of the trace list. The dashboard accepts OTLP/gRPC on port `4317` and OTLP/HTTP on port `4318` for other languages.

To inspect a request, open the dashboard and select **Structured Logs** or **Traces**. Then call `http://localhost:8000/`. The API, Dapr invocation, and workflow should appear as services in the trace view. If the API returns a 503, search Structured Logs for `Could not deliver payload to the workflow service`; the exception details are included in the log record.

The Dapr tracing configuration is [`k8s/observability.yaml`](k8s/observability.yaml); it samples every trace for this development environment. Dapr sidecar console logs remain available with the `kubectl logs ... -c daprd` commands below; the dashboard receives the app's OTLP logs and Dapr's OTLP traces. Dashboard data is intended for local diagnosis and is not persisted across dashboard pod restarts. Reduce the sampling rate and configure access control before using this setup outside local development.

## FastAPI reload and PyCharm debugging

Tilt syncs changes under each service's `src` directory into its container. Uvicorn `--reload` restarts that service automatically. Changes to dependency files, the Dockerfile, or Tilt/Kubernetes configuration trigger a rebuild or redeploy instead.

Tilt forwards these ports to your machine:

| Service | HTTP | PyCharm debugger |
| --- | ---: | ---: |
| API | `localhost:8000` | `localhost:5678` |
| Workflow | `localhost:8001` | `localhost:5679` |

In PyCharm, create a **Run | Edit Configurations | Attach to DAP** configuration for each service:

1. Set the remote address to `localhost` and the port to `5678` for API or `5679` for workflow.
2. Add a path mapping from the local repository root to `/app` in the container.
3. Start the debugger configuration before sending the request that should hit a breakpoint.

Set breakpoints in `packages/api/src/api/app.py` or `packages/workflow/src/workflow/app.py`. To step through the workflow request, attach to both services and call `http://localhost:8000/`. PyCharm's [Attach to DAP](https://www.jetbrains.com/help/pycharm/run-debug-configuration-attach-to-dap.html) configuration connects to the `debugpy` server running with each FastAPI process.

## Debugging with Tilt and Kubernetes

Tilt's UI shows each resource's status, build output, and application logs. You can also inspect the cluster directly:

```bash
kubectl get pods -n communication-agent -o wide
kubectl describe pods -n communication-agent
kubectl get events -n communication-agent --sort-by=.lastTimestamp
```

The API and workflow pods each contain the app and a Dapr sidecar. Read their logs separately:

```bash
kubectl logs -n communication-agent deployment/api -c api -f
kubectl logs -n communication-agent deployment/api -c daprd -f
kubectl logs -n communication-agent deployment/workflow -c workflow -f
kubectl logs -n communication-agent deployment/workflow -c daprd -f
```

After calling the API, the workflow app log should show `Payload received`. If a pod is not ready, check the pod events and the `daprd` logs for sidecar startup or invocation errors.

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
