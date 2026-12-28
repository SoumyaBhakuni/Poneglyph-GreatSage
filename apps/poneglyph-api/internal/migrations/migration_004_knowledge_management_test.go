package migrations

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func migrationTestURI() (string, error) {
	if uri := strings.TrimSpace(os.Getenv("MONGO_TEST_URI")); uri != "" {
		return uri, nil
	}

	if uri := strings.TrimSpace(os.Getenv("MONGO_URI")); uri != "" {
		return uri, nil
	}

	username := os.Getenv("MONGO_ROOT_USERNAME")
	password := os.Getenv("MONGO_ROOT_PASSWORD")

	if username == "" || password == "" {
		return "", fmt.Errorf(
			"set MONGO_TEST_URI, MONGO_URI, or MongoDB credentials",
		)
	}

	host := os.Getenv("MONGO_HOST")
	if host == "" {
		host = "127.0.0.1"
	}

	port := os.Getenv("MONGO_PORT")
	if port == "" {
		port = "27017"
	}

	credentials := url.UserPassword(username, password).String()

	return fmt.Sprintf(
		"mongodb://%s@%s:%s/?authSource=admin&replicaSet=rs0",
		credentials,
		host,
		port,
	), nil
}

func TestKnowledgeManagementMigrationIntegration(t *testing.T) {
	if os.Getenv("MONGO_TEST_INTEGRATION") != "1" {
		t.Skip("set MONGO_TEST_INTEGRATION=1 to run MongoDB integration test")
	}

	uri, err := migrationTestURI()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		60*time.Second,
	)
	defer cancel()

	client, err := mongo.Connect(
		options.Client().ApplyURI(uri),
	)
	if err != nil {
		t.Fatalf("connect MongoDB: %v", err)
	}

	defer func() {
		disconnectCtx, disconnectCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer disconnectCancel()

		if err := client.Disconnect(disconnectCtx); err != nil {
			t.Errorf("disconnect MongoDB: %v", err)
		}
	}()

	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("ping MongoDB: %v", err)
	}

	databaseName := fmt.Sprintf(
		"poneglyph_migration_test_%d",
		time.Now().UnixNano(),
	)

	db := client.Database(databaseName)

	defer func() {
		dropCtx, dropCancel := context.WithTimeout(
			context.Background(),
			15*time.Second,
		)
		defer dropCancel()

		if err := db.Drop(dropCtx); err != nil {
			t.Errorf("drop temporary test database: %v", err)
		}
	}()

	// Insert a pre-existing record to prove the migration preserves data.
	sentinelID := bson.NewObjectID()

	_, err = db.Collection("entities").InsertOne(ctx, bson.M{
		"_id":           sentinelID,
		"canonicalName": "Existing Entity",
		"testMarker":    "must-survive",
	})
	if err != nil {
		t.Fatalf("insert sentinel entity: %v", err)
	}

	migration := KnowledgeManagementMigration{}

	// First application.
	if err := migration.Up(ctx, db); err != nil {
		t.Fatalf("first migration application: %v", err)
	}

	// Second application verifies idempotency.
	if err := migration.Up(ctx, db); err != nil {
		t.Fatalf("second migration application: %v", err)
	}

	requiredIndexes := map[string][]string{
		"entities": {
			"idx_entities_type_normalized_name",
			"idx_entities_type_normalized_aliases",
			"idx_entities_source_documents",
			"idx_entities_extraction_results",
			"idx_entities_verification_status",
			"idx_entities_merged_into",
		},
		"relationships": {
			"idx_relationships_from_status_type",
			"idx_relationships_to_status_type",
			"idx_relationships_extraction_results",
			"idx_relationships_verification_status",
		},
		"entity_resolution_candidates": {
			"idx_resolution_candidate_pair_status",
			"idx_resolution_candidate_queue",
		},
		"entity_merge_suggestions": {
			"idx_merge_suggestions_pair_status",
			"idx_merge_suggestions_applied_merge",
		},
		"entity_merge_records": {
			"idx_merge_surviving_created",
			"idx_merge_absorbed_created",
			"idx_merge_suggestion",
		},
		"knowledge_history": {
			"idx_knowledge_history_target",
			"idx_knowledge_history_created",
		},
	}

	for collectionName, expectedIndexes := range requiredIndexes {
		t.Run(collectionName, func(t *testing.T) {
			collection := db.Collection(collectionName)

			cursor, err := collection.Indexes().List(ctx)
			if err != nil {
				t.Fatalf("list indexes: %v", err)
			}

			var indexes []bson.M
			if err := cursor.All(ctx, &indexes); err != nil {
				t.Fatalf("decode indexes: %v", err)
			}

			found := make(map[string]bool)

			for _, index := range indexes {
				name, ok := index["name"].(string)
				if ok {
					found[name] = true
				}
			}

			for _, expected := range expectedIndexes {
				if !found[expected] {
					t.Errorf("expected index %q was not created", expected)
				}
			}
		})
	}

	// Verify that the original record remains unchanged.
	var sentinel bson.M

	if err := db.Collection("entities").
		FindOne(ctx, bson.M{"_id": sentinelID}).
		Decode(&sentinel); err != nil {
		t.Fatalf("read sentinel entity: %v", err)
	}

	if sentinel["testMarker"] != "must-survive" {
		t.Fatal("migration modified the pre-existing entity")
	}

	count, err := db.Collection("entities").CountDocuments(
		ctx,
		bson.M{},
	)
	if err != nil {
		t.Fatalf("count entities: %v", err)
	}

	if count != 1 {
		t.Fatalf("expected exactly one existing entity, got %d", count)
	}
}
