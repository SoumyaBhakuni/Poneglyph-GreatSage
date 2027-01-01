# Phase 6 Architecture & Verification Notes: Poneglyph API ↔ Great Sage

## Topology & Ports
- **Host API:** `poneglyph-api` on `127.0.0.1:8080`
- **PostgreSQL:** `5434` (Great Sage outbox/inbox, lease/job state)
- **RabbitMQ:** `5673` (AMQP), `15673` (Management HTTP API); exchanges/queues include `poneglyph.events`, `poneglyph.results.v1`, `poneglyph.results.dlq`, `great-sage.jobs.v1`, `great-sage.jobs.dlq`, `great-sage.processing`
- **MongoDB (`rs0`):** `127.0.0.1:27017` holds the live `poneglyph` data queried by `poneglyph-api`. Note the port split: `docker compose exec -T mongodb` (host-mapped `27018`) has returned empty collections during verification runs.

## Go Toolchain Alignment
- `packages/shared-contracts/go.mod`, `apps/great-sage/go.mod`, and `apps/poneglyph-api/go.mod` are aligned on `go 1.24` (committed in `56992f2`, with `apps/poneglyph-api/go.sum` tidied).
- Keep external CI workflows and Go Dockerfiles aligned to `1.24` if required by the release gate.

## Data & Contract Boundaries
- **Two-repository split:** `extraction_result_event_repository.go` (`extraction_result_events`) is separate from `extraction_result_repository.go` (`extraction_results`) to preserve idempotency without overwriting approved/corrected records.
- **Migrations:** `runner.go` registers `001`–`005` (`ExtractionResultEventsMigration{}`) with unique tracking via `uq_schema_migrations_name`.
- **Manual retry fencing:** `ManualRetry` initializes replacement jobs with `dispatchVersion: 1` (verified in `processing_job_lease_integration_test.go`, committed in `d987b18`).

## Verified State & Known Caveats
- **Unit & race tests:** Passed across all three modules (`gofmt`, `go vet`, `go test -race -count=1`, `go build`).
- **Mongo integration tests:** Passed under `-race` with `MONGO_TEST_INTEGRATION=1` against `127.0.0.1:27017` (`rs0`), including `TestManualRetryCreatesNewJob` and outbox concurrency/backoff tests.
- **Live smoke:** `smoke_great_sage.sh` passed (`events: 5`, `results: 2`, `jobs: 11`; DLQs at `0`).
- **Open gaps before final sign-off:**
  - Ollama (`127.0.0.1:11434`) was down during verification (heuristic fallback only).
  - `great-sage.processing` still holds `1` queued message with `0` active consumers.
  - No build-tagged/env-gated PostgreSQL integration tests currently exist in `apps/great-sage`.
  - Remaining Section 4 drills: `agreement` and `bill` E2E fixtures (confirming `eligibleForTraining: false`, no auto-approval, no silent canonical graph writes), PDF/OCR edge cases, ACK-failure redelivery, true `< current` stale-version fencing, and mid-flight restarts.
