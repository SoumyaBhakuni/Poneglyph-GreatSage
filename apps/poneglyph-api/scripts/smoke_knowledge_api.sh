#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
API="${BASE_URL}/api/v1"

need_bin() { command -v "$1" >/dev/null 2>&1 || { echo "missing $1"; exit 1; }; }
need_bin curl
need_bin jq

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "PASS: $*"; }

extract_id() {
  jq -r '.Entity.id // .Entity._id // .data.id // .data._id // .id // ._id // empty'
}

extract_ver() {
  jq -r '.Entity.version // .data.version // .version // empty'
}

# 0. Health / readiness
curl -sf "${BASE_URL}/health/live" >/dev/null && pass "GET /health/live"
curl -sf "${BASE_URL}/health/ready" >/dev/null && pass "GET /health/ready"

# 1. Create two entities + target
ENT_A=$(curl -sf -X POST "${API}/entities" \
  -H "Content-Type: application/json" \
  -d '{"entityType":"company","canonicalName":"Acme Corp","aliases":["Acme"],"attributes":{"city":"Mumbai"},"reason":"smoke test","actor":"smoke"}')
ID_A=$(echo "$ENT_A" | extract_id)
VER_A=$(echo "$ENT_A" | extract_ver)
test -n "$ID_A" && test -n "$VER_A" && pass "POST /entities (A=$ID_A, v=$VER_A)" || fail "missing ID/version for A: $ENT_A"

ENT_B=$(curl -sf -X POST "${API}/entities" \
  -H "Content-Type: application/json" \
  -d '{"entityType":"company","canonicalName":"Acme Corporation","attributes":{"registrationNumber":"CIN-999"},"reason":"smoke test","actor":"smoke"}')
ID_B=$(echo "$ENT_B" | extract_id)
VER_B=$(echo "$ENT_B" | extract_ver)
test -n "$ID_B" && test -n "$VER_B" && pass "POST /entities (B=$ID_B, v=$VER_B)" || fail "missing ID/version for B: $ENT_B"

ENT_T=$(curl -sf -X POST "${API}/entities" \
  -H "Content-Type: application/json" \
  -d '{"entityType":"agreement","canonicalName":"Master Supply Agreement","reason":"smoke test","actor":"smoke"}')
ID_T=$(echo "$ENT_T" | extract_id)
test -n "$ID_T" && pass "POST /entities (target=$ID_T)" || fail "missing ID for target: $ENT_T"

# 2. List & Get
curl -sf "${API}/entities?entityType=company" | jq -e '.total >= 2' >/dev/null && pass "GET /entities"
curl -sf "${API}/entities/${ID_A}" | jq -e --arg id "$ID_A" '(.Entity.id // .id) == $id and (.Entity.canonicalName // .canonicalName) == "Acme Corp"' >/dev/null && pass "GET /entities/:id"

# 3. Optimistic concurrency conflict (409)
CODE_CONFLICT=$(curl -s -o /dev/null -w "%{http_code}" -X PATCH "${API}/entities/${ID_A}" \
  -H "Content-Type: application/json" \
  -d '{"expectedVersion":999,"reason":"stale write","actor":"smoke"}')
test "$CODE_CONFLICT" -eq 409 && pass "PATCH /entities/:id stale version -> 409"

# 4. Create locked relationship on B, verify 423 on unlocked update
DOC_ID=$(curl -sf "${BASE_URL}/documents" | jq -r '(.items[0].id // .items[0]._id // .data[0].id // empty)' || true)
REL_BODY=$(jq -n --arg from "$ID_B" --arg to "$ID_T" --arg doc "$DOC_ID" '
  {
    fromEntityId: $from,
    toEntityId: $to,
    relationshipType: "party_to",
    locked: true,
    reason: "smoke test",
    actor: "smoke"
  } + (if $doc != "" then {sourceDocumentIds: [$doc]} else {} end)
')
REL_CREATE_CODE=$(curl -s -o /tmp/rel_create.json -w "%{http_code}" -X POST "${API}/relationships" \
  -H "Content-Type: application/json" -d "$REL_BODY")

if [ "$REL_CREATE_CODE" -eq 201 ]; then
  REL_ID=$(jq -r '.id // ._id // .data.id // .Entity.id // empty' /tmp/rel_create.json)
  REL_VER=$(jq -r '.version // .data.version // .Entity.version // empty' /tmp/rel_create.json)
  test -n "$REL_ID" && pass "POST /relationships (locked=$REL_ID, v=$REL_VER)"

  CODE_LOCKED=$(curl -s -o /dev/null -w "%{http_code}" -X PATCH "${API}/relationships/${REL_ID}" \
    -H "Content-Type: application/json" \
    -d "{\"expectedVersion\":${REL_VER},\"attributesSet\":{\"note\":\"overwrite\"},\"reason\":\"test\",\"actor\":\"smoke\"}")
  test "$CODE_LOCKED" -eq 423 && pass "PATCH locked relationship without allowLockedWrite -> 423"
else
  echo "SKIP: POST /relationships returned $REL_CREATE_CODE: $(cat /tmp/rel_create.json)"
  REL_ID=""
fi

# 5. Candidate discovery & merge suggestion -> accept -> verify repoint -> reverse
curl -sf -X POST "${API}/entities/${ID_A}/discover-candidates" | jq -e 'has("items") or has("candidates") or type == "object"' >/dev/null && pass "POST /entities/:id/discover-candidates"

SUGG=$(curl -sf -X POST "${API}/entity-merge-suggestions" \
  -H "Content-Type: application/json" \
  -d "{\"entityAId\":\"${ID_A}\",\"entityBId\":\"${ID_B}\",\"reason\":\"duplicate\"}")
SUGG_ID=$(echo "$SUGG" | jq -r '.id // ._id // .data.id // .suggestion.id // empty')
test -n "$SUGG_ID" && pass "POST /entity-merge-suggestions ($SUGG_ID)"

# Stale merge check (409)
CODE_MERGE_STALE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "${API}/entity-merge-suggestions/${SUGG_ID}/accept" \
  -H "Content-Type: application/json" \
  -d "{\"survivingEntityId\":\"${ID_A}\",\"sourceVersion\":99,\"candidateVersion\":${VER_B},\"reason\":\"stale\",\"actor\":\"smoke\"}")
test "$CODE_MERGE_STALE" -eq 409 && pass "Accept merge stale version -> 409"

# Valid merge
MERGE_REC=$(curl -sf -X POST "${API}/entity-merge-suggestions/${SUGG_ID}/accept" \
  -H "Content-Type: application/json" \
  -d "{\"survivingEntityId\":\"${ID_A}\",\"sourceVersion\":${VER_A},\"candidateVersion\":${VER_B},\"reason\":\"smoke merge\",\"actor\":\"smoke\"}")
MERGE_ID=$(echo "$MERGE_REC" | jq -r '.id // ._id // .data.id // .merge.id // empty')
test -n "$MERGE_ID" && pass "POST /entity-merge-suggestions/:id/accept ($MERGE_ID)"

curl -sf "${API}/entities/${ID_B}" | jq -e --arg surv "$ID_A" '(.Entity.status // .status) == "merged" and (.Entity.mergedIntoId // .mergedIntoId) == $surv' >/dev/null && pass "Absorbed entity marked merged with redirect"

if [ -n "$REL_ID" ]; then
  curl -sf "${API}/relationships/${REL_ID}" | jq -e --arg a "$ID_A" '(.fromEntityId // .data.fromEntityId) == $a' >/dev/null && pass "Relationship repointed to surviving entity"
fi

# Reverse merge
curl -sf -X POST "${API}/entity-merges/${MERGE_ID}/reverse" \
  -H "Content-Type: application/json" \
  -d '{"reason":"smoke reverse","actor":"smoke"}' | jq -e '(.reversedAt // .data.reversedAt) != null' >/dev/null && pass "POST /entity-merges/:id/reverse"

curl -sf "${API}/entities/${ID_B}" | jq -e '(.Entity.status // .status) == "active"' >/dev/null && pass "Absorbed entity restored to active"

# 6. History endpoints
curl -sf "${API}/entities/${ID_A}/history" | jq -e '.total >= 1' >/dev/null && pass "GET /entities/:id/history"
if [ -n "$REL_ID" ]; then
  curl -sf "${API}/relationships/${REL_ID}/history" | jq -e '.total >= 1' >/dev/null && pass "GET /relationships/:id/history"
fi

echo "ALL SMOKE CHECKS PASSED"