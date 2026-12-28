package repository

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRelationshipRepositoryNilGuards(t *testing.T) {
	repo := NewRelationshipRepository(nil, nil, nil)
	ctx := context.Background()

	if err := repo.Create(ctx, nil); err == nil {
		t.Fatal("expected error creating nil relationship")
	}
	if _, err := repo.GetByID(ctx, bson.NewObjectID()); err == nil {
		t.Fatal("expected error for uninitialized collection")
	}
}
