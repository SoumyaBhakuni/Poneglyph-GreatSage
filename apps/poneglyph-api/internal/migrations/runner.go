package migrations

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type Migration interface {
	Name() string
	Up(ctx context.Context, db *mongo.Database) error
}

type MigrationRecord struct {
	ID        bson.ObjectID `bson:"_id,omitempty"`
	Name      string        `bson:"name"`
	AppliedAt time.Time     `bson:"appliedAt"`
}

var registeredMigrations = []Migration{
	InitialIndexesMigration{},
	ProcessingJobsMigration{},
	OutboxMigration{},
	KnowledgeManagementMigration{},
	ExtractionResultEventsMigration{},
}

func Run(
	ctx context.Context,
	db *mongo.Database,
	log *slog.Logger,
) error {
	migrationCollection := db.Collection("schema_migrations")

	_, err := migrationCollection.Indexes().CreateOne(
		ctx,
		mongo.IndexModel{
			Keys: bson.D{
				{Key: "name", Value: 1},
			},
			Options: options.Index().
				SetName("uq_schema_migrations_name").
				SetUnique(true),
		},
	)
	if err != nil {
		return fmt.Errorf("create migration tracking index: %w", err)
	}

	for _, migration := range registeredMigrations {
		var existing MigrationRecord

		err := migrationCollection.FindOne(
			ctx,
			bson.D{{Key: "name", Value: migration.Name()}},
		).Decode(&existing)

		if err == nil {
			log.Info(
				"Database migration already applied",
				slog.String("migration", migration.Name()),
			)
			continue
		}

		if err != mongo.ErrNoDocuments {
			return fmt.Errorf(
				"check migration %s: %w",
				migration.Name(),
				err,
			)
		}

		log.Info(
			"Applying database migration",
			slog.String("migration", migration.Name()),
		)

		if err := migration.Up(ctx, db); err != nil {
			return fmt.Errorf(
				"apply migration %s: %w",
				migration.Name(),
				err,
			)
		}

		record := MigrationRecord{
			Name:      migration.Name(),
			AppliedAt: time.Now().UTC(),
		}

		if _, err := migrationCollection.InsertOne(ctx, record); err != nil {
			return fmt.Errorf(
				"record migration %s: %w",
				migration.Name(),
				err,
			)
		}

		log.Info(
			"Database migration completed",
			slog.String("migration", migration.Name()),
		)
	}

	return nil
}
