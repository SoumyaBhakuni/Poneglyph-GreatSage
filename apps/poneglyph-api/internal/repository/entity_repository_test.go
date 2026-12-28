package repository

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestEntityRepositoryNilAndEmptyGuards(t *testing.T) {
	repo := NewEntityRepository(nil, nil, nil)
	ctx := context.Background()

	if err := repo.Create(ctx, nil); err == nil {
		t.Fatal("expected error creating nil entity")
	}

	items, err := repo.GetByIDs(ctx, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("expected empty slice, got %d", len(items))
	}

	items, err = repo.FindByIdentifier(ctx, "company", "", "123")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("expected empty slice, got %d", len(items))
	}

	_ = bson.NewObjectID()
}
