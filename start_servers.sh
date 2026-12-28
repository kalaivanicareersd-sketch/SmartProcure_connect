#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

if [[ -z "${PGPASSWORD:-}" ]]; then
  read -rsp "PostgreSQL password: " PGPASSWORD
  echo
fi

export PGHOST="${PGHOST:-127.0.0.1}"
export PGPORT="${PGPORT:-5432}"
export PGDATABASE="${PGDATABASE:-SmartProcure}"
export PGUSER="${PGUSER:-postgres}"
export PGPASSWORD
export REDIS_HOST="${REDIS_HOST:-127.0.0.1}"
export REDIS_PORT="${REDIS_PORT:-6379}"
export REDIS_DB="${REDIS_DB:-0}"

PIDS=()
cleanup() {
  echo "Stopping all 8 platform servers..."
  for pid in "${PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

for cfg in servers/platform_*.yaml; do
  echo "Starting $cfg ..."
  rpk connect run "$cfg" &
  PIDS+=("$!")
done

echo "All 8 Redpanda Connect platform servers running (ports 8001-8008). Press Ctrl+C to stop."
wait
