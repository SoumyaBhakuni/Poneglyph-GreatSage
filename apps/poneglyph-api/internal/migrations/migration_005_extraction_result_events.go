package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type ExtractionResultEventsMigration struct{}

func (ExtractionResultEventsMigration) Name() string {
	return "005_extraction_result_events"
}

func (ExtractionResultEventsMigration) Up(
	ctx context.Context,
	db *mongo.Database,
) error {
	if err := ensureCollection(ctx, db, "extraction_result_events"); err != nil {
		return err
	}

	indexes := []mongo.IndexModel{
		{
			Keys: bson.D{{Key: "eventId", Value: 1}},
			Options: options.Index().
				SetName("uq_extraction_result_events_event_id").
				SetUnique(true),
		},
		{
			Keys: bson.D{
				{Key: "jobId", Value: 1},
				{Key: "dispatchVersion", Value: 1},
				{Key: "attempt", Value: 1},
			},
			Options: options.Index().
				SetName("idx_result_events_job_dispatch_attempt"),
		},
		{
			Keys: bson.D{
				{Key: "documentId", Value: 1},
				{Key: "receivedAt", Value: -1},
			},
			Options: options.Index().
				SetName("idx_result_events_document_received"),
		},
		{
			Keys: bson.D{
				{Key: "processingRunId", Value: 1},
			},
			Options: options.Index().
				SetName("idx_result_events_processing_run"),
		},
	}

	if _, err := db.Collection("extraction_result_events").Indexes().CreateMany(
		ctx,
		indexes,
	); err != nil {
		return fmt.Errorf("create extraction result event indexes: %w", err)
	}

	return nil
}
