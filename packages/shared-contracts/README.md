# Shared Contracts

Houses the JSON Schemas and generated Go contract types shared between `apps/poneglyph-api` and `apps/great-sage`.

## Verification

Run inside `packages/shared-contracts`:

- `go mod tidy`
- `gofmt -l .`
- `go vet ./...`
- `go test -count=1 ./...`
- `go test -race -count=1 ./...`
- `go build ./...`

## Notes
- Module target: `go 1.24`.
- Keep envelope fields (`eventId`, `eventType`, `schemaVersion`, `source`, `occurredAt`, `correlationId`, `payload`) aligned with `result_consumer.go` and `OutboxRelay`.
