package repository

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/database"
	"poneglyph-api/internal/logger"
	"poneglyph-api/internal/models"
)

func TestEntityRepositoryIntegrationLifecycle(t *testing.T) {
	if os.Getenv("MONGO_TEST_INTEGRATION") != "1" {
		t.Skip("set MONGO_TEST_INTEGRATION=1 to run MongoDB integration tests")
	}

	uri := os.Getenv("MONGODB_URI")
	if uri == "" {
		t.Skip("MONGODB_URI is required for MongoDB integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("poneglyph_km_test_%d", time.Now().UTC().UnixNano())
	log := logger.New("error")

	mongoDB, err := database.Connect(ctx, uri, dbName, log)
	if err != nil {
		t.Fatalf("connect MongoDB: %v", err)
	}
	defer func() {
		_ = mongoDB.Database.Drop(context.Background())
		_ = mongoDB.Close(context.Background())
	}()

	historyRepo := NewKnowledgeHistoryRepository(mongoDB.Database)
	entityRepo := NewEntityRepository(mongoDB.Database, mongoDB.Client, historyRepo)

	docID := bson.NewObjectID()
	extID := bson.NewObjectID()
	now := time.Now().UTC()

	entity := &models.Entity{
		EntityType:          "company",
		CanonicalName:       "Northstar Holdings Ltd",
		Aliases:             []string{"Northstar"},
		NormalizedName:      "northstar holdings ltd",
		NormalizedAliases:   []string{"northstar"},
		Attributes:          bson.M{"registrationNumber": "REG-900", "city": "Mumbai"},
		SourceDocumentIDs:   []bson.ObjectID{docID},
		ExtractionResultIDs: []bson.ObjectID{extID},
		Status:              models.EntityStatusActive,
		Verification:        models.KnowledgeVerification{Status: models.KnowledgeVerificationNotReviewed},
	}

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		Action:     KnowledgeActionEntityCreated,
		Provenance: models.KnowledgeProvenance{
			Origin:     models.KnowledgeOriginManualEntry,
			Actor:      "test-runner",
			RecordedAt: now,
		},
	}

	if err := entityRepo.CreateWithHistory(ctx, entity, entry); err != nil {
		t.Fatalf("CreateWithHistory: %v", err)
	}

	got, err := entityRepo.GetByID(ctx, entity.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if got.CanonicalName != "Northstar Holdings Ltd" || got.Version != 1 {
		t.Fatalf("unexpected entity: %+v", got)
	}

	byName, err := entityRepo.FindByNormalizedName(ctx, "company", "northstar holdings ltd")
	if err != nil || len(byName) != 1 {
		t.Fatalf("FindByNormalizedName failed: len=%d err=%v", len(byName), err)
	}

	byAlias, err := entityRepo.FindByAlias(ctx, "company", "northstar")
	if err != nil || len(byAlias) != 1 {
		t.Fatalf("FindByAlias failed: len=%d err=%v", len(byAlias), err)
	}

	byIDAttr, err := entityRepo.FindByIdentifier(ctx, "company", "registrationNumber", "REG-900")
	if err != nil || len(byIDAttr) != 1 {
		t.Fatalf("FindByIdentifier failed: len=%d err=%v", len(byIDAttr), err)
	}

	// Update preserving attributes + optimistic concurrency check.
	updated, err := entityRepo.UpdateWithVersion(
		ctx,
		entity.ID,
		1,
		bson.M{"attributes.city": "Pune"},
		nil,
		nil,
		nil,
		&models.KnowledgeHistoryEntry{
			TargetType: models.KnowledgeTargetEntity,
			TargetID:   entity.ID,
			Action:     KnowledgeActionAttributeUpdated,
			Provenance: models.KnowledgeProvenance{Origin: models.KnowledgeOriginHumanCorrection, RecordedAt: now},
		},
	)
	if err != nil {
		t.Fatalf("UpdateWithVersion: %v", err)
	}
	if updated.Version != 2 || updated.Attributes["registrationNumber"] != "REG-900" || updated.Attributes["city"] != "Pune" {
		t.Fatalf("unexpected updated entity: %+v", updated)
	}

	// Stale version must conflict.
	_, err = entityRepo.UpdateWithVersion(ctx, entity.ID, 1, bson.M{"attributes.city": "Delhi"}, nil, nil, nil, nil)
	if err != ErrEntityVersionConflict {
		t.Fatalf("expected ErrEntityVersionConflict, got %v", err)
	}

	history, total, err := entityRepo.GetHistory(ctx, entity.ID, 0, 20)
	if err != nil {
		t.Fatalf("GetHistory: %v", err)
	}
	if total < 2 || len(history) < 2 {
		t.Fatalf("expected at least 2 history entries, got total=%d len=%d", total, len(history))
	}
}
