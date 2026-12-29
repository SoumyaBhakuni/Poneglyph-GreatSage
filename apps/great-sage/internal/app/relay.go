package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/database"
)

type OutboxPublisher interface {
	Publish(ctx context.Context, routingKey string, eventID string, body []byte) error
}

type OutboxRelay struct {
	store     *database.InboxOutboxStore
	publisher OutboxPublisher
	logger    *slog.Logger
	interval  time.Duration
	batchSize int
}

func NewOutboxRelay(
	store *database.InboxOutboxStore,
	publisher OutboxPublisher,
	logger *slog.Logger,
	interval time.Duration,
	batchSize int,
) *OutboxRelay {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	if batchSize <= 0 {
		batchSize = 25
	}
	return &OutboxRelay{
		store:     store,
		publisher: publisher,
		logger:    logger,
		interval:  interval,
		batchSize: batchSize,
	}
}

func (r *OutboxRelay) Run(ctx context.Context) error {
	if r.store == nil || r.publisher == nil {
		<-ctx.Done()
		return nil
	}

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		r.flushOnce(ctx)

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (r *OutboxRelay) flushOnce(ctx context.Context) {
	rows, err := r.store.ClaimPendingOutbox(ctx, r.batchSize)
	if err != nil {
		if r.logger != nil {
			r.logger.Error("failed to claim pending outbox events", "error", err)
		}
		return
	}

	for _, row := range rows {
		if err := r.publisher.Publish(ctx, row.RoutingKey, row.EventID, row.PayloadJSON); err != nil {
			backoff := time.Duration(row.Attempts+1) * 15 * time.Second
			if backoff > 5*time.Minute {
				backoff = 5 * time.Minute
			}
			_ = r.store.MarkOutboxRetry(ctx, row.EventID, time.Now().UTC().Add(backoff))
			if r.logger != nil {
				r.logger.Warn("outbox publish failed, scheduled retry",
					"event_id", row.EventID,
					"routing_key", row.RoutingKey,
					"attempts", row.Attempts+1,
					"error", err,
				)
			}
			continue
		}

		if err := r.store.MarkOutboxPublished(ctx, row.EventID); err != nil && r.logger != nil {
			r.logger.Error("failed to mark outbox event published",
				"event_id", row.EventID,
				"error", err,
			)
		}
	}
}
