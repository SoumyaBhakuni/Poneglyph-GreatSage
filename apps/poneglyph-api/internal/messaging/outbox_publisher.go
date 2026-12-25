package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"poneglyph-api/internal/models"
)

var ErrNoPendingOutbox = errors.New("no pending outbox event")

type OutboxPublisher struct {
	db     *mongo.Database
	rabbit *RabbitMQ
	log    *slog.Logger
}

func NewOutboxPublisher(
	db *mongo.Database,
	rabbit *RabbitMQ,
	log *slog.Logger,
) *OutboxPublisher {
	return &OutboxPublisher{
		db:     db,
		rabbit: rabbit,
		log:    log,
	}
}

func (p *OutboxPublisher) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			for {
				err := p.PublishOne(ctx)

				if errors.Is(err, ErrNoPendingOutbox) {
					break
				}

				if err != nil {
					p.log.Error(
						"Outbox publishing failed",
						slog.String("error", err.Error()),
					)
					break
				}
			}
		}
	}
}

func (p *OutboxPublisher) PublishOne(ctx context.Context) error {
	now := time.Now().UTC()

	filter := bson.M{
		"$or": []bson.M{
			{
				"status": "pending",
				"$or": []bson.M{
					{"nextAttemptAt": bson.M{"$exists": false}},
					{"nextAttemptAt": nil},
					{"nextAttemptAt": bson.M{"$lte": now}},
				},
			},
			{
				"status":         "publishing",
				"leaseExpiresAt": bson.M{"$lte": now},
			},
		},
	}

	update := bson.M{
		"$set": bson.M{
			"status":         "publishing",
			"lockedAt":       now,
			"leaseExpiresAt": now.Add(30 * time.Second),
		},
		"$inc": bson.M{"attempts": 1},
	}

	opts := options.FindOneAndUpdate().
		SetSort(bson.D{{Key: "createdAt", Value: 1}}).
		SetReturnDocument(options.After)

	var event models.OutboxEvent

	err := p.db.Collection("outbox_events").
		FindOneAndUpdate(ctx, filter, update, opts).
		Decode(&event)

	if errors.Is(err, mongo.ErrNoDocuments) {
		return ErrNoPendingOutbox
	}
	if err != nil {
		return fmt.Errorf("claim outbox event: %w", err)
	}

	body := map[string]any{
		"eventId":    event.ID.Hex(),
		"eventType":  event.EventType,
		"occurredAt": now,
	}

	for key, value := range event.Payload {
		body[key] = value
	}

	message, err := json.Marshal(body)
	if err != nil {
		p.release(ctx, &event)
		return fmt.Errorf("encode outbox event: %w", err)
	}

	publishCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := p.rabbit.PublishConfirmed(
		publishCtx,
		event.EventType,
		message,
	); err != nil {
		p.release(ctx, &event)
		return fmt.Errorf("publish event %s: %w", event.ID.Hex(), err)
	}

	publishedAt := time.Now().UTC()

	result, err := p.db.Collection("outbox_events").UpdateOne(
		ctx,
		bson.M{
			"_id":      event.ID,
			"status":   "publishing",
			"lockedAt": event.LockedAt,
		},
		bson.M{
			"$set": bson.M{
				"status":      "published",
				"publishedAt": publishedAt,
			},
			"$unset": bson.M{
				"lockedAt":       "",
				"leaseExpiresAt": "",
				"nextAttemptAt":  "",
			},
		},
	)
	if err != nil {
		return fmt.Errorf("mark outbox event published: %w", err)
	}

	if result.MatchedCount != 1 {
		return fmt.Errorf("outbox event lease was lost after publishing")
	}

	p.log.Info(
		"Outbox event published",
		slog.String("eventId", event.ID.Hex()),
		slog.String("eventType", event.EventType),
	)

	return nil
}

func (p *OutboxPublisher) release(
	ctx context.Context,
	event *models.OutboxEvent,
) {
	seconds := math.Pow(2, float64(event.Attempts))
	if seconds > 300 {
		seconds = 300
	}

	nextAttempt := time.Now().UTC().Add(
		time.Duration(seconds) * time.Second,
	)

	_, err := p.db.Collection("outbox_events").UpdateOne(
		ctx,
		bson.M{
			"_id":      event.ID,
			"status":   "publishing",
			"lockedAt": event.LockedAt,
		},
		bson.M{
			"$set": bson.M{
				"status":        "pending",
				"nextAttemptAt": nextAttempt,
			},
			"$unset": bson.M{
				"lockedAt":       "",
				"leaseExpiresAt": "",
			},
		},
	)

	if err != nil {
		p.log.Error(
			"Failed to release outbox event",
			slog.String("eventId", event.ID.Hex()),
			slog.String("error", err.Error()),
		)
	}
}
