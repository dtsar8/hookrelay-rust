#!/usr/bin/env bash
# Run the full test suite. If DATABASE_URL is already set, use it as-is;
# otherwise spin up an ephemeral Postgres via Docker.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -n "${DATABASE_URL:-}" ]; then
  echo "Using DATABASE_URL from environment"
  cargo test -- --test-threads=1
  exit 0
fi

PORT="${TEST_PG_PORT:-55432}"
NAME="rusthook-test-pg"
cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

docker run -d --name "$NAME" \
  -e POSTGRES_USER=rusthook \
  -e POSTGRES_PASSWORD=rusthook \
  -e POSTGRES_DB=rusthook_test \
  -p "127.0.0.1:${PORT}:5432" \
  postgres:16-alpine >/dev/null

for _ in $(seq 1 60); do
  if docker exec "$NAME" pg_isready -U rusthook >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

DATABASE_URL="postgres://rusthook:rusthook@127.0.0.1:${PORT}/rusthook_test" \
  cargo test -- --test-threads=1
