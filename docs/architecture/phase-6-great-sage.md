# Phase 6 Architecture & Verification Notes: Poneglyph API ↔ Great Sage

## Topology & Ports
- Host API: `poneglyph-api` on `127.0.0.1:8080`
- PostgreSQL: `5434` (Great Sage inbox/outbox, lease/job state)
- RabbitMQ: `5673` (AMQP), `15673` (Management HTTP API)
- MongoDB (`rs0`): `127.0.0.1:27017` holds the live `poneglyph` data (`docker compose exec -T mongodb` / `27018` has returned empty collections during verification runs)

## Go Toolchain Alignment
- `packages/shared-contracts`, `apps/great-sage`, and `apps/poneglyph-api` are all pinned to `go 1.24` with no `toolchain` directive (`3b76f40`).
- Note: under a Go 1.26 host binary, running `go mod tidy` can try to bump `apps/poneglyph-api/go.mod` back to `1.26.0`; re-apply `go mod edit -go=1.24 -toolchain=none` if needed or run gates inside a Go 1.24 toolchain.

## Data & Contract Boundaries
- Two-repository split: `extraction_result_event_repository.go` (`extraction_result_events`) is separate from `extraction_result_repository.go` (`extraction_results`).
- Migrations `001`–`005` (`ExtractionResultEventsMigration{}`) are registered in `runner.go`.
- `resultEnvelope` camelCase JSON tags (`eventId`, `eventType`, `schemaVersion`, `source`, `occurredAt`, `correlationId`, `payload`) match `OutboxRelay` publishing; earlier `result message identity mismatch` log entries came from synthetic/test deliveries missing `eventId`.
- `ManualRetry` initializes replacement jobs with `dispatchVersion: 1` (`d987b18`).

## Verified State
- All three Go modules pass `gofmt`, `go vet`, `go test -count=1`, `go test -race -count=1`, and `go build`.
- MongoDB lease/outbox integration tests passed under `-race` against `127.0.0.1:27017`.
- Live E2E fixtures (`agreement`, `bill`, and prior `identification_document`) succeeded with `status: pending_review`, `eligibleForTraining: false`, and `entities: 0` / `relationships: 0`.
- Empty and corrupt PDF uploads returned `HTTP 400`; unauthenticated `/internal/v1/.../heartbeat` returned `HTTP 401`.
- `poneglyph.results.dlq` (12 synthetic test messages) was purged to `0`, and `apps/poneglyph-api/scripts/smoke_great_sage.sh` was updated (`323d90c`) to query the RabbitMQ Management API (`127.0.0.1:15673`) instead of hanging on `docker compose exec -T rabbitmq`.

## Explicit Sign-Off Waivers
- **PostgreSQL integration tests:** No build-tagged or env-gated PG integration tests exist in `apps/great-sage`.
- **LLM runtime:** Ollama (`127.0.0.1:11434`) was offline during verification; heuristic fallback only.
- **Unrun live drills:** Authenticated stale-`dispatchVersion` heartbeat (`PONEGLYPH_WORKER_TOKEN` not exposed in shell/compose env), ACK-failure redelivery, and mid-flight API/worker/dependency restarts remain unexecuted in live shell runs.
- **Backlog note:** `great-sage.processing` still had `3` unconsumed messages (`0` consumers) at last check.

## Go 1.27 Alignment & Phase 6 Closeout Snapshot (cd85855)
- Toolchain: All three modules (`packages/shared-contracts`, `apps/great-sage`, `apps/poneglyph-api`) unified on Go `1.27`; `make verify-go127` is the authoritative unit/race/build gate (`pdfcpu@v0.16.4` retained).
- Integration note: `apps/poneglyph-api` MongoDB integration tests require `MONGO_TEST_INTEGRATION=1` against `rs0` and are not guaranteed by `make verify-go127` alone.
- Deferred / On Hold (scheduled for follow-up):
  - Live Ollama extraction (`127.0.0.1:11434`, `qwen2.5:7b` + `llm.NewLocalClient` 4-arg wiring / schema enforcement)
  - `apps/great-sage` PostgreSQL integration suite
  - Live ACK-failure redelivery, authenticated stale-`dispatchVersion` heartbeat, and mid-flight restart/outage drills
  - Full PDF/OCR edge-case matrix and missing package unit tests (`cmd/worker`, `internal/database`, `internal/migrations`, `internal/pdf`)
  - Phase 7–10 scope items
