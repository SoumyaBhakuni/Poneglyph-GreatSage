# Great Sage Worker

Consumes `great-sage.jobs.v1` from RabbitMQ, executes the document-processing pipeline (`fetch_processing_input`, `download_document`, `inspect_pdf`, `extract_text`, `normalize_text`), persists inbox/outbox state in PostgreSQL, and publishes `extraction.completed` / `extraction.failed` events via `OutboxRelay`.

## Local Verification

Run inside `apps/great-sage`:

- `go mod tidy`
- `gofmt -l .`
- `go vet ./...`
- `go test -count=1 ./...`
- `go test -race -count=1 ./...`
- `go build ./...`

## Notes
- Module target: `go 1.24`.
- Falls back to heuristic extraction when Ollama (`127.0.0.1:11434`) is unreachable.
- No build-tagged PostgreSQL integration tests are currently checked in.
