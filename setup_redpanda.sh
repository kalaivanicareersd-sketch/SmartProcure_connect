#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

REGISTRY="${SCHEMA_REGISTRY_URL:-http://localhost:18081}"

echo "1/2 Creating 10 SmartProcure Redpanda topics..."
existing=$(docker exec redpanda-0 rpk topic list)

create_topic() {
  local topic="$1"
  local partitions="$2"
  local iceberg_mode="${3:-}"
  if printf '%s\n' "$existing" | awk -v t="$topic" '$1 == t {found=1} END {exit !found}'; then
    printf '  Already exists: %s\n' "$topic"
  else
    if [[ -n "$iceberg_mode" ]]; then
      docker exec redpanda-0 rpk topic create "$topic" --partitions "$partitions" --replicas 3 \
        -c "redpanda.iceberg.mode=${iceberg_mode}" -c "redpanda.iceberg.target.lag.ms=15000"
    else
      docker exec redpanda-0 rpk topic create "$topic" --partitions "$partitions" --replicas 3
    fi
  fi
}

# Iceberg-enabled business topics
create_topic "product-observations" 8 "value_schema_id_prefix"
create_topic "notification-status-events" 3 "value_schema_id_prefix"
create_topic "user-events" 3 "value_schema_id_prefix"

# Stream-only business topics
create_topic "product-price-cdc" 3
create_topic "user-notification-events" 3

# DLQ topics (Connect processing/delivery failures; Iceberg ~dlq tables are auto-created by Redpanda)
create_topic "normalization-sku-dlq" 1
create_topic "user-notification-events-dlq" 1

echo "2/2 Registering 5 Avro schemas in Schema Registry ($REGISTRY)..."
for topic in product-observations product-price-cdc user-notification-events notification-status-events user-events; do
  subject="${topic}-value"
  payload=$(python3 -c 'import json,sys; print(json.dumps({"schemaType":"AVRO","schema":open(sys.argv[1]).read()}))' "schemas/${topic}.avsc")
  printf '  Registering %s -> ' "$subject"
  curl --fail-with-body -sS -X POST "$REGISTRY/subjects/$subject/versions" \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --data-binary "$payload"
  echo
done

echo "Done! All 10 topics and 5 schemas ready."
