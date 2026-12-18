#!/usr/bin/env bash
set -euo pipefail

namespace=communication-agent
pod=postgres-0
sql_file=third_party/pgque-v0.3.0-rc.2/pgque.sql

kubectl wait --namespace "$namespace" --for=condition=Ready pod/"$pod" --timeout=180s
kubectl exec --namespace "$namespace" -i "$pod" -- sh -c \
  'exec psql --username="$POSTGRES_USER" --dbname="$POSTGRES_DB" --single-transaction --set=ON_ERROR_STOP=1' \
  < "$sql_file"

version="$(kubectl exec --namespace "$namespace" "$pod" -- sh -c \
  'psql --username="$POSTGRES_USER" --dbname="$POSTGRES_DB" --tuples-only --no-align --command="select pgque.version()"')"
if [ "$version" != '0.3.0-rc.2' ]; then
  echo "Expected PgQue 0.3.0-rc.2, found $version" >&2
  exit 1
fi
echo "Installed PgQue $version"
