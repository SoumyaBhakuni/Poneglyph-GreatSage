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

func TestBatch3RelationshipsResolutionAndMergeIntegration(t *testing.T) {
	if os.Getenv("MONGO_TEST_INTEGRATION") != "1" {
		t.Skip("set MONGO_TEST_INTEGRATION=1 to run MongoDB integration tests")
	}
	uri := os.Getenv("MONGODB_URI")
	if uri == "" {
		t.Skip("MONGODB_URI is required for MongoDB integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("poneglyph_km_b3_%d", time.Now().UTC().UnixNano())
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
	relRepo := NewRelationshipRepository(mongoDB.Database, mongoDB.Client, historyRepo)
	resRepo := NewEntityResolutionRepository(mongoDB.Database)
	mergeRepo := NewEntityMergeRepository(mongoDB.Database, mongoDB.Client, historyRepo)

	docID := bson.NewObjectID()
	now := time.Now().UTC()

	entA := &models.Entity{
		EntityType:        "company",
		CanonicalName:     "Alpha Corp",
		NormalizedName:    "alpha corp",
		Attributes:        bson.M{"city": "Mumbai"},
		SourceDocumentIDs: []bson.ObjectID{docID},
		Status:            models.EntityStatusActive,
		Verification:      models.KnowledgeVerification{Status: models.KnowledgeVerificationNotReviewed},
	}
	entB := &models.Entity{
		EntityType:        "company",
		CanonicalName:     "Alpha Corporation",
		NormalizedName:    "alpha corporation",
		Attributes:        bson.M{"registrationNumber": "CIN-001"},
		SourceDocumentIDs: []bson.ObjectID{docID},
		Status:            models.EntityStatusActive,
		Verification:      models.KnowledgeVerification{Status: models.KnowledgeVerificationNotReviewed},
	}
	entTarget := &models.Entity{
		EntityType:        "agreement",
		CanonicalName:     "Master Supply Agreement",
		NormalizedName:    "master supply agreement",
		SourceDocumentIDs: []bson.ObjectID{docID},
		Status:            models.EntityStatusActive,
		Verification:      models.KnowledgeVerification{Status: models.KnowledgeVerificationNotReviewed},
	}

	if err := entityRepo.Create(ctx, entA); err != nil {
		t.Fatalf("create entA: %v", err)
	}
	if err := entityRepo.Create(ctx, entB); err != nil {
		t.Fatalf("create entB: %v", err)
	}
	if err := entityRepo.Create(ctx, entTarget); err != nil {
		t.Fatalf("create entTarget: %v", err)
	}

	// Relationship on absorbed entity B -> repointed to surviving entity A on merge.
	rel := &models.Relationship{
		FromEntityID:      entB.ID,
		ToEntityID:        entTarget.ID,
		RelationshipType:  "party_to",
		Status:            models.RelationshipStatusActive,
		SourceDocumentIDs: []bson.ObjectID{docID},
		Attributes:        bson.M{"locked": true},
		Verification:      models.KnowledgeVerification{Status: models.KnowledgeVerificationApproved},
	}
	if err := relRepo.Create(ctx, rel); err != nil {
		t.Fatalf("create rel: %v", err)
	}

	cand, err := resRepo.UpsertCandidate(ctx, &models.EntityResolutionCandidate{
		EntityAID: entA.ID,
		EntityBID: entB.ID,
		Score:     0.9,
		Signals:   []models.EntityResolutionSignal{{Method: models.ResolutionMethodSimilarity, Score: 0.9}},
	})
	if err != nil {
		t.Fatalf("upsert candidate: %v", err)
	}
	if cand.Status != models.ResolutionCandidatePending {
		t.Fatalf("expected pending candidate, got %s", cand.Status)
	}

	sugg := &models.EntityMergeSuggestion{
		EntityAID:    entA.ID,
		EntityBID:    entB.ID,
		EvidenceHash: "hash-1",
		Status:       models.MergeSuggestionPending,
	}
	if err := resRepo.CreateMergeSuggestion(ctx, sugg); err != nil {
		t.Fatalf("create merge suggestion: %v", err)
	}

	// Stale version must fail.
	_, err = mergeRepo.ExecuteMerge(
		ctx, &sugg.ID, entA.ID, 99, entB.ID, 1,
		[]string{"Alpha Corporation"}, []string{"alpha corporation"},
		bson.M{"city": "Mumbai", "registrationNumber": "CIN-001"},
		[]bson.ObjectID{docID}, nil,
		"duplicate company", "reviewer",
		models.KnowledgeProvenance{Origin: models.KnowledgeOriginHumanCorrection, RecordedAt: now},
	)
	if err != ErrEntityVersionConflict {
		t.Fatalf("expected ErrEntityVersionConflict, got %v", err)
	}

	// Valid merge repoints relationship and marks B merged.
	rec, err := mergeRepo.ExecuteMerge(
		ctx, &sugg.ID, entA.ID, 1, entB.ID, 1,
		[]string{"Alpha Corporation"}, []string{"alpha corporation"},
		bson.M{"city": "Mumbai", "registrationNumber": "CIN-001"},
		[]bson.ObjectID{docID}, nil,
		"duplicate company", "reviewer",
		models.KnowledgeProvenance{Origin: models.KnowledgeOriginHumanCorrection, RecordedAt: now},
	)
	if err != nil {
		t.Fatalf("ExecuteMerge: %v", err)
	}

	repointed, err := relRepo.GetByID(ctx, rel.ID)
	if err != nil || repointed.FromEntityID != entA.ID {
		t.Fatalf("expected rel repointed to entA, got %+v err=%v", repointed, err)
	}

	absorbed, err := entityRepo.GetByID(ctx, entB.ID)
	if err != nil || absorbed.Status != models.EntityStatusMerged || absorbed.MergedIntoID == nil || *absorbed.MergedIntoID != entA.ID {
		t.Fatalf("expected entB merged into entA, got %+v err=%v", absorbed, err)
	}

	// Reverse merge restores B and original relationship endpoint.
	if _, err := mergeRepo.ReverseMerge(
		ctx, rec.ID, "false merge", "reviewer",
		models.KnowledgeProvenance{Origin: models.KnowledgeOriginHumanCorrection, RecordedAt: now},
	); err != nil {
		t.Fatalf("ReverseMerge: %v", err)
	}

	restoredRel, err := relRepo.GetByID(ctx, rel.ID)
	if err != nil || restoredRel.FromEntityID != entB.ID {
		t.Fatalf("expected rel restored to entB, got %+v err=%v", restoredRel, err)
	}
	restoredB, err := entityRepo.GetByID(ctx, entB.ID)
	if err != nil || restoredB.Status != models.EntityStatusActive || restoredB.MergedIntoID != nil {
		t.Fatalf("expected entB active after reversal, got %+v err=%v", restoredB, err)
	}
}
