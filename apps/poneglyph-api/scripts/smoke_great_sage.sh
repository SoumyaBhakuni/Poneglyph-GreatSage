#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$ROOT_DIR"

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

API_URL="${API_URL:-http://127.0.0.1:8080}"
MGMT_URL="${MGMT_URL:-http://127.0.0.1:15673}"
RABBIT_USER="${RABBITMQ_DEFAULT_USER:-poneglyph}"
RABBIT_PASS="${RABBITMQ_DEFAULT_PASS:-}"
MONGO_HOST_ADDR="${MONGO_HOST:-127.0.0.1}"
MONGO_HOST_PORT="${MONGO_PORT:-27017}"
MONGO_DB="${MONGO_DATABASE:-poneglyph}"
MONGO_USER="${MONGO_ROOT_USERNAME:-}"
MONGO_PASS="${MONGO_ROOT_PASSWORD:-}"
API_LOG="${API_LOG:-/tmp/poneglyph-api.log}"

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || { echo "missing required command: $1" >&2; exit 1; }
}

require_cmd curl
require_cmd jq
require_cmd mongosh

echo "[1/5] Checking API readiness..."
curl -fsS "${API_URL}/health/ready" | jq -e '.status == "ready"' >/dev/null

echo "[2/5] Checking RabbitMQ consumers and DLQ baseline..."
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages consumers | awk '
  $1 == "poneglyph.results.v1" && $3 < 1 { exit 1 }
  $1 == "great-sage.jobs.v1" && $3 < 1 { exit 1 }
  $1 == "poneglyph.results.dlq" && $2 != 0 { exit 2 }
  $1 == "great-sage.jobs.dlq" && $2 != 0 { exit 2 }
'

MONGO_URI="mongodb://${MONGO_USER}:${MONGO_PASS}@${MONGO_HOST_ADDR}:${MONGO_HOST_PORT}/${MONGO_DB}?authSource=admin"

echo "[3/5] Capturing pre-drill Mongo counts..."
BEFORE_COUNTS=$(mongosh --quiet "$MONGO_URI" --eval '
  print(JSON.stringify({
    events: db.extraction_result_events.countDocuments(),
    results: db.extraction_results.countDocuments(),
    jobs: db.processing_jobs.countDocuments()
  }));
')
echo "before: ${BEFORE_COUNTS}"

echo "[4/5] Replaying latest extraction.completed event for idempotency check..."
DUP_FILE="$(mktemp /tmp/smoke-dup-XXXXXX.json)"
trap 'rm -f "$DUP_FILE"' EXIT

mongosh --quiet "$MONGO_URI" --eval '
  const doc = db.extraction_result_events.findOne({eventType: "extraction.completed"}, {_id:0});
  if (!doc) quit(2);
  print(JSON.stringify({
    eventId: doc.eventId,
    eventType: doc.eventType,
    schemaVersion: doc.schemaVersion || "1.0",
    source: doc.source || "great-sage",
    occurredAt: doc.occurredAt || new Date().toISOString(),
    correlationId: doc.correlationId || doc.eventId,
    payload: doc.payload
  }));
' > "$DUP_FILE"

DUP_ID="$(jq -r '.eventId' "$DUP_FILE")"
DUP_TYPE="$(jq -r '.eventType' "$DUP_FILE")"

curl -fsS -u "${RABBIT_USER}:${RABBIT_PASS}" \
  -X POST "${MGMT_URL}/api/exchanges/%2F/poneglyph.events/publish" \
  -H 'content-type: application/json' \
  -d "$(jq -n \
    --arg rk "$DUP_TYPE" \
    --arg mid "$DUP_ID" \
    --arg type "$DUP_TYPE" \
    --rawfile payload "$DUP_FILE" \
    '{
      properties: {
        content_type: "application/json",
        delivery_mode: 2,
        message_id: $mid,
        type: $type
      },
      routing_key: $rk,
      payload: $payload,
      payload_encoding: "string"
    }')" | jq -e '.routed == true' >/dev/null

sleep 1

echo "[5/5] Verifying idempotency log and unchanged counts..."
grep -q "event_id=${DUP_ID}.*duplicate=true" "$API_LOG"

AFTER_COUNTS=$(mongosh --quiet "$MONGO_URI" --eval '
  print(JSON.stringify({
    events: db.extraction_result_events.countDocuments(),
    results: db.extraction_results.countDocuments(),
    jobs: db.processing_jobs.countDocuments()
  }));
')
echo "after:  ${AFTER_COUNTS}"

[[ "$BEFORE_COUNTS" == "$AFTER_COUNTS" ]]
echo "SMOKE OK"
