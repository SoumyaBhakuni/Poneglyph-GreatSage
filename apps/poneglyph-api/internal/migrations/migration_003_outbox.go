package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type OutboxMigration struct{}

func (OutboxMigration) Name() string {
	return "003_outbox"
}

func (OutboxMigration) Up(
	ctx context.Context,
	db *mongo.Database,
) error {
	collection := db.Collection("outbox_events")

	indexes := []mongo.IndexModel{
		{
			Keys: bson.D{
				{Key: "status", Value: 1},
				{Key: "nextAttemptAt", Value: 1},
				{Key: "createdAt", Value: 1},
			},
			Options: options.Index().SetName("idx_outbox_pending_due"),
		},
		{
			Keys: bson.D{
				{Key: "status", Value: 1},
				{Key: "leaseExpiresAt", Value: 1},
			},
			Options: options.Index().SetName("idx_outbox_expired_lease"),
		},
		{
			Keys: bson.D{
				{Key: "aggregateId", Value: 1},
				{Key: "createdAt", Value: 1},
			},
			Options: options.Index().SetName("idx_outbox_aggregate_created"),
		},
	}

	_, err := collection.Indexes().CreateMany(ctx, indexes)
	if err != nil {
		return fmt.Errorf("create outbox indexes: %w", err)
	}

	return nil
}
