#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONTEXT=kind-communication-agent
KUBECTL=(kubectl --context "$CONTEXT")
ESO_VERSION=2.11.0

if ! kind get clusters | grep -qx communication-agent; then
  echo "Kind cluster communication-agent does not exist. Run the cluster setup in README.md first." >&2
  exit 1
fi

echo "==> Installing External Secrets Operator ${ESO_VERSION} in ${CONTEXT}"
helm upgrade --install external-secrets external-secrets \
  --repo https://charts.external-secrets.io --version "$ESO_VERSION" \
  --kube-context "$CONTEXT" --namespace external-secrets --create-namespace \
  --wait --timeout 10m >/dev/null

token_available=false
if [[ -n "${OP_SERVICE_ACCOUNT_TOKEN:-}" ]]; then
  token="$OP_SERVICE_ACCOUNT_TOKEN"
  token_available=true
elif "${KUBECTL[@]}" -n external-secrets get secret onepassword-service-account >/dev/null 2>&1; then
  token=""
  token_available=true
else
  token=""
  if [[ -t 0 ]]; then
    read -rsp "1Password service account token for the LocalDevelopment vault (Enter skips): " token
    echo
    if [[ -n "$token" ]]; then token_available=true; fi
  else
    echo "==> No 1Password service account token supplied; External Secrets is installed, but OpenRouter will not sync yet."
  fi
fi

if [[ -n "$token" ]]; then
  printf %s "$token" | "${KUBECTL[@]}" -n external-secrets create secret generic onepassword-service-account \
    --from-file=token=/dev/stdin --dry-run=client -o yaml | "${KUBECTL[@]}" apply -f - >/dev/null
fi

"${KUBECTL[@]}" apply -f "$ROOT/k8s/secrets/cluster-secret-store.yaml" >/dev/null
"${KUBECTL[@]}" apply -f "$ROOT/k8s/secrets/openrouter.yaml" >/dev/null

if [[ "$token_available" != true ]]; then
  echo "==> ExternalSecret applied, but no 1Password service account token is configured."
  echo "    Set OP_SERVICE_ACCOUNT_TOKEN or rerun this script and enter the LocalDevelopment vault token."
  exit 0
fi

echo "==> Waiting for the openrouter Secret"
"${KUBECTL[@]}" -n communication-agent wait \
  --for=condition=Ready externalsecret/openrouter --timeout=5m
echo "==> OpenRouter secret is ready; its value was not printed."
