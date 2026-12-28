package repository

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestEntityResolutionRepositoryNilGuards(t *testing.T) {
	repo := NewEntityResolutionRepository(nil)
	ctx := context.Background()

	if _, err := repo.UpsertCandidate(ctx, nil); err == nil {
		t.Fatal("expected error for nil candidate")
	}
	if err := repo.CreateMergeSuggestion(ctx, nil); err == nil {
		t.Fatal("expected error for nil merge suggestion")
	}
	if _, err := repo.GetCandidateByID(ctx, bson.NewObjectID()); err == nil {
		t.Fatal("expected error for uninitialized collection")
	}
}
