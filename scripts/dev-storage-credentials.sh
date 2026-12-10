#!/usr/bin/env bash
set -euo pipefail

namespace=communication-agent
kubectl get namespace "$namespace" >/dev/null 2>&1 || kubectl create namespace "$namespace" >/dev/null

if ! kubectl get secret rustfs-credentials -n "$namespace" >/dev/null 2>&1; then
  access_key="rustfs$(openssl rand -hex 6)"
  secret_key="$(openssl rand -hex 24)"
  kubectl create secret generic rustfs-credentials -n "$namespace" \
    --from-literal=RUSTFS_ACCESS_KEY="$access_key" \
    --from-literal=RUSTFS_SECRET_KEY="$secret_key" >/dev/null
fi

if ! kubectl get secret postgres-credentials -n "$namespace" >/dev/null 2>&1; then
  password="$(openssl rand -base64 36 | tr -d '\n')"
  kubectl create secret generic postgres-credentials -n "$namespace" \
    --from-literal=POSTGRES_USER=communication_agent \
    --from-literal=POSTGRES_PASSWORD="$password" \
    --from-literal=POSTGRES_DB=communication_agent >/dev/null
fi
