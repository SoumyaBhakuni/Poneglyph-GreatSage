package repository

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestEntityMergeRepositoryNilGuards(t *testing.T) {
	repo := NewEntityMergeRepository(nil, nil, nil)
	if _, err := repo.GetByID(context.Background(), bson.NewObjectID()); err == nil {
		t.Fatal("expected error for uninitialized collection")
	}
}
