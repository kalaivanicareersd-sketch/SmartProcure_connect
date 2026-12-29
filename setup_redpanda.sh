#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:18081}"

echo "1/2 Creating Redpanda Iceberg & DLQ topics..."
for topic in product-observations user-events user-notification-events; do
  docker exec redpanda-0 rpk topic create "$topic" -p 3 -r 3 \
    -c redpanda.iceberg.mode=value_schema_id_prefix \
    -c redpanda.iceberg.target.lag.ms=15000 || true
done

for topic in product-price-cdc user-notifications normalization-sku-dlq user-notifications-dlq; do
  docker exec redpanda-0 rpk topic create "$topic" -p 1 -r 3 || true
done

echo "2/2 Registering Avro schemas in Schema Registry ($SCHEMA_REGISTRY_URL)..."
register_schema() {
  local subject="$1"
  local file="$2"
  local payload
  payload=$(python3 -c 'import json,sys; print(json.dumps({"schema": open(sys.argv[1]).read()}))' "$file")
  echo -n "  $subject -> "
  curl -sS -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "$payload" \
    "${SCHEMA_REGISTRY_URL}/subjects/${subject}/versions"
  echo
}

register_schema "product-observations-value" "schemas/product_observations.avsc"
register_schema "user-events-value" "schemas/user_events.avsc"
register_schema "user-notification-events-value" "schemas/user_notifications.avsc"

echo "Done! Topics & schemas ready."
