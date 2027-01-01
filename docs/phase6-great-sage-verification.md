# Phase 6 Verification & Runbook: poneglyph-api ↔ Great Sage

## Topology & Port Notes
- `poneglyph-api` runs on the host and reads connection settings from `.env` (`MONGO_HOST=127.0.0.1`, `MONGO_PORT=27017`, `RABBITMQ_URL` on `5673`).
- Docker Compose publishes `poneglyph-mongodb` on `127.0.0.1:27018->27017/tcp`. Always verify which Mongo instance is serving traffic before interpreting collection counts.
- RabbitMQ Management HTTP API is exposed on `127.0.0.1:15673`.

## Replica-Set Recovery (`rs0`)
If `poneglyph-mongodb` reports `Does not have a valid replica set config` or a stale member IP after container/network churn:
1. Authenticate against `admin` using `MONGO_ROOT_USERNAME` and `MONGO_ROOT_PASSWORD`.
2. Reconfigure `rs0` to the container's current host (`rs.reconfig({ _id: 'rs0', members: [{ _id: 0, host: '<host>:27017' }] }, { force: true })`).

## Result Consumer Contract
- `ResultConsumer` requires matching AMQP `message_id`/`type` and JSON `eventId`/`eventType`, plus a non-nil `payload` object.
- Persistence validation expects `dispatchVersion > 0`, `attempt > 0`, `workerId`, and `processingRunId`/run ID.
- Malformed, mismatched, or invalid payloads are rejected to `poneglyph.results.dlq`.

## Verified Live Drills
- **Drill A (Duplicate `eventId` idempotency):** Replaying `evt-done-6b37cdd2dfc3951e1f9d157b` logged `duplicate=true` without changing `extraction_result_events`, `extraction_results`, or `processing_jobs` counts.
- **Drill B (Invalid/stale dispatch fencing):** Publishing `dispatchVersion: 0` with a new `eventId` was rejected at persistence (`result payload has invalid dispatch identity`) and routed to `poneglyph.results.dlq` without mutating DB counts. Cover stale-but-positive `dispatchVersion` comparisons in integration tests.
- **Drill C (Fresh E2E ingestion):** Uploading a valid 1-page PDF to `POST /documents` (`documentType=bill`) returned `201 Created`, published `processing.job_requested`, and persisted the extraction result.

## Smoke Check
Run `./apps/poneglyph-api/scripts/smoke_great_sage.sh` after verifying `poneglyph.results.dlq` and `great-sage.jobs.dlq` are empty.
