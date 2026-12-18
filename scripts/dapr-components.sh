#!/usr/bin/env bash
set -euo pipefail

CONTEXT=kind-communication-agent
KUBECTL=(kubectl --context "$CONTEXT")

if ! kind get clusters | grep -qx communication-agent; then
  echo "Kind cluster communication-agent does not exist. Run the cluster setup in README.md first." >&2
  exit 1
fi

"${KUBECTL[@]}" -n default get secret dapr-dev-redis >/dev/null 2>&1 || {
  echo "Dapr's dev Redis Secret is missing. Run 'dapr init --kubernetes --dev --wait' first." >&2
  exit 1
}

# Dapr components and their Kubernetes secrets are namespace-scoped. Copy only
# the local dev Redis credentials into this app namespace; never print values.
"${KUBECTL[@]}" -n default get secret dapr-dev-redis -o json |
  python3 -c 'import json,sys; source=json.load(sys.stdin); print(json.dumps({"apiVersion":"v1","kind":"Secret","metadata":{"name":"dapr-dev-redis","namespace":"communication-agent"},"type":source.get("type","Opaque"),"data":source["data"]}))' |
  "${KUBECTL[@]}" apply -f - >/dev/null

"${KUBECTL[@]}" apply -f "$(dirname "$(dirname "${BASH_SOURCE[0]}")")/k8s/dapr-state-store.yaml" >/dev/null
echo "Dapr actor state store configured for communication-agent."
