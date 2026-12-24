package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type ProcessingJobsMigration struct{}

func (ProcessingJobsMigration) Name() string {
	return "002_processing_jobs"
}

func (ProcessingJobsMigration) Up(
	ctx context.Context,
	db *mongo.Database,
) error {
	jobs := db.Collection("processing_jobs")

	indexes := []mongo.IndexModel{
		{
			Keys: bson.D{
				{Key: "status", Value: 1},
				{Key: "nextAttemptAt", Value: 1},
			},
			Options: options.Index().SetName("idx_jobs_status_next_attempt"),
		},
		{
			Keys: bson.D{
				{Key: "status", Value: 1},
				{Key: "leaseExpiresAt", Value: 1},
			},
			Options: options.Index().SetName("idx_jobs_status_lease_expiry"),
		},
		{
			Keys: bson.D{
				{Key: "documentId", Value: 1},
				{Key: "status", Value: 1},
				{Key: "createdAt", Value: -1},
			},
			Options: options.Index().SetName("idx_jobs_document_status_created"),
		},
		{
			Keys: bson.D{
				{Key: "updatedAt", Value: -1},
			},
			Options: options.Index().SetName("idx_jobs_updated"),
		},
	}

	_, err := jobs.Indexes().CreateMany(ctx, indexes)
	if err != nil {
		return fmt.Errorf("create processing job indexes: %w", err)
	}

	// Backfill fields for jobs created before this migration.
	_, err = jobs.UpdateMany(
		ctx,
		bson.M{
			"dispatchVersion": bson.M{"$exists": false},
		},
		bson.M{
			"$set": bson.M{
				"dispatchVersion": int64(0),
			},
		},
	)
	if err != nil {
		return fmt.Errorf("backfill processing job dispatch version: %w", err)
	}

	return nil
}
