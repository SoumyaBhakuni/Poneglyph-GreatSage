# Poneglyph + Great Sage

Monorepo for the Poneglyph API and Great Sage document-processing worker.

## Layout
- `packages/shared-contracts` — JSON Schemas and generated Go contract types (Go `1.24`).
- `apps/poneglyph-api` — Host API on `127.0.0.1:8080`, MongoDB (`rs0`), RabbitMQ consumer (`poneglyph.results.v1`).
- `apps/great-sage` — Worker consuming `great-sage.jobs.v1`, PostgreSQL inbox/outbox, `OutboxRelay` publisher.
- `docs/architecture/phase-6-great-sage.md` — Phase 6 verification notes and waivers.

## Local Ports
- `poneglyph-api`: `127.0.0.1:8080`
- PostgreSQL: `5434`
- RabbitMQ: `5673` (AMQP), `15673` (Management API)
- MongoDB (`rs0`): `127.0.0.1:27017`

## Common Commands
- `make verify` — Run `gofmt`, `go vet`, `go test -count=1`, `go test -race -count=1`, and `go build` across all three modules.
- `make verify-go124` — Run the same gate inside a `golang:1.24` Docker container (avoids Go `1.26` host `go.mod` drift).
- `make smoke` — Run `apps/poneglyph-api/scripts/smoke_great_sage.sh`.
- `make check-go124` — Check `go.mod`, CI workflows, and Dockerfiles for Go `1.24` alignment.
