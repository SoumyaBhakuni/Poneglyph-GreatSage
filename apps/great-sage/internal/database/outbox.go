package database

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type InboxRecord struct {
	EventID       string
	EventType     string
	SchemaVersion string
	CorrelationID string
	Payload       any
}

type OutboxRecord struct {
	EventID       string
	EventType     string
	SchemaVersion string
	AggregateID   string
	RoutingKey    string
	Payload       any
}

type OutboxEventRow struct {
	EventID       string          `json:"eventId"`
	EventType     string          `json:"eventType"`
	SchemaVersion string          `json:"schemaVersion"`
	AggregateID   string          `json:"aggregateId"`
	RoutingKey    string          `json:"routingKey"`
	PayloadJSON   json.RawMessage `json:"payloadJson"`
	Attempts      int             `json:"attempts"`
	CreatedAt     time.Time       `json:"createdAt"`
}

type InboxOutboxStore struct {
	pool *pgxpool.Pool
}

func NewInboxOutboxStore(pool *pgxpool.Pool) *InboxOutboxStore {
	return &InboxOutboxStore{pool: pool}
}

// RecordInboxAndOutbox atomically records a newly seen inbox event and enqueues
// its result event in outbox_events within one PostgreSQL transaction.
// Returns alreadyProcessed=true if event_id already exists in inbox_events.
func (s *InboxOutboxStore) RecordInboxAndOutbox(
	ctx context.Context,
	inbox InboxRecord,
	outbox OutboxRecord,
) (bool, error) {
	if s == nil || s.pool == nil {
		return false, fmt.Errorf("database pool is nil")
	}
	if strings.TrimSpace(inbox.EventID) == "" {
		return false, fmt.Errorf("inbox eventId is required")
	}
	if strings.TrimSpace(outbox.RoutingKey) == "" {
		return false, fmt.Errorf("outbox routingKey is required")
	}

	inboxJSON, err := json.Marshal(inbox.Payload)
	if err != nil {
		return false, fmt.Errorf("marshal inbox payload: %w", err)
	}
	outboxEnvelope := map[string]any{
		"eventId":       outbox.EventID,
		"eventType":     outbox.EventType,
		"schemaVersion": outbox.SchemaVersion,
		"source":        "great-sage",
		"occurredAt":    time.Now().UTC().Format(time.RFC3339Nano),
		"correlationId": outbox.EventID,
		"payload":       outbox.Payload,
	}
	outboxJSON, err := json.Marshal(outboxEnvelope)
	if err != nil {
		return false, fmt.Errorf("marshal outbox payload: %w", err)
	}

	now := time.Now().UTC()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		INSERT INTO inbox_events (
			event_id, event_type, schema_version, correlation_id, payload_json, received_at, processed_at
		)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6, $6)
		ON CONFLICT (event_id) DO NOTHING
	`, inbox.EventID, inbox.EventType, inbox.SchemaVersion, inbox.CorrelationID, string(inboxJSON), now)
	if err != nil {
		return false, fmt.Errorf("insert inbox_events: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return true, nil
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (
			event_id, event_type, schema_version, aggregate_id, routing_key, payload_json,
			status, attempts, next_attempt_at, created_at
		)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, 'pending', 0, $7, $7)
	`, outbox.EventID, outbox.EventType, outbox.SchemaVersion, outbox.AggregateID, outbox.RoutingKey, string(outboxJSON), now)
	if err != nil {
		return false, fmt.Errorf("insert outbox_events: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit inbox/outbox tx: %w", err)
	}
	return false, nil
}

func (s *InboxOutboxStore) ClaimPendingOutbox(ctx context.Context, limit int) ([]OutboxEventRow, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("database pool is nil")
	}
	if limit <= 0 {
		limit = 25
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin claim outbox tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		WITH claimed AS (
			SELECT event_id
			FROM outbox_events
			WHERE status = 'pending'
			  AND next_attempt_at <= NOW()
			ORDER BY created_at ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_events o
		SET status = 'publishing',
		    next_attempt_at = NOW() + INTERVAL '30 seconds'
		FROM claimed c
		WHERE o.event_id = c.event_id
		RETURNING o.event_id, o.event_type, o.schema_version, o.aggregate_id,
		          o.routing_key, o.payload_json, o.attempts, o.created_at
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("claim pending outbox_events: %w", err)
	}
	defer rows.Close()

	var out []OutboxEventRow
	for rows.Next() {
		var row OutboxEventRow
		if err := rows.Scan(
			&row.EventID,
			&row.EventType,
			&row.SchemaVersion,
			&row.AggregateID,
			&row.RoutingKey,
			&row.PayloadJSON,
			&row.Attempts,
			&row.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan outbox_events row: %w", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox_events rows: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit claim outbox tx: %w", err)
	}
	return out, nil
}

func (s *InboxOutboxStore) MarkOutboxPublished(ctx context.Context, eventID string) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("database pool is nil")
	}
	if strings.TrimSpace(eventID) == "" {
		return fmt.Errorf("eventID is required")
	}

	_, err := s.pool.Exec(ctx, `
		UPDATE outbox_events
		SET status = 'published',
		    published_at = NOW()
		WHERE event_id = $1
	`, eventID)
	if err != nil {
		return fmt.Errorf("mark outbox_events published: %w", err)
	}
	return nil
}

func (s *InboxOutboxStore) MarkOutboxRetry(ctx context.Context, eventID string, nextAttemptAt time.Time) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("database pool is nil")
	}
	if strings.TrimSpace(eventID) == "" {
		return fmt.Errorf("eventID is required")
	}
	if nextAttemptAt.IsZero() {
		nextAttemptAt = time.Now().UTC().Add(15 * time.Second)
	}

	_, err := s.pool.Exec(ctx, `
		UPDATE outbox_events
		SET status = 'pending',
		    attempts = attempts + 1,
		    next_attempt_at = $2
		WHERE event_id = $1
	`, eventID, nextAttemptAt.UTC())
	if err != nil {
		return fmt.Errorf("schedule outbox_events retry: %w", err)
	}
	return nil
}
