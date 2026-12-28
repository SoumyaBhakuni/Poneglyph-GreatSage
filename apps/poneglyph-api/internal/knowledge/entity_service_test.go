package knowledge

import (
	"context"
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
)

type stubDocLookup struct {
	existing map[bson.ObjectID]*models.Document
	err      error
}

func (s *stubDocLookup) FindByID(_ context.Context, id bson.ObjectID) (*models.Document, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.existing == nil {
		return nil, nil
	}
	return s.existing[id], nil
}

func TestEntityServiceCreateValidationAndNormalization(t *testing.T) {
	ctx := context.Background()
	svc := NewEntityService(nil, nil, nil)

	_, err := svc.CreateEntity(ctx, CreateEntityInput{
		EntityType:    "unknown_type",
		CanonicalName: "Example",
	})
	if !errors.Is(err, ErrInvalidEntityType) {
		t.Fatalf("expected ErrInvalidEntityType, got %v", err)
	}

	_, err = svc.CreateEntity(ctx, CreateEntityInput{
		EntityType:    "person",
		CanonicalName: "   ",
	})
	if !errors.Is(err, ErrInvalidCanonicalName) {
		t.Fatalf("expected ErrInvalidCanonicalName, got %v", err)
	}

	docID := bson.NewObjectID()
	svcWithDocs := NewEntityService(nil, nil, &stubDocLookup{existing: map[bson.ObjectID]*models.Document{}})
	_, err = svcWithDocs.CreateEntity(ctx, CreateEntityInput{
		EntityType:        "company",
		CanonicalName:     "Acme",
		SourceDocumentIDs: []bson.ObjectID{docID},
	})
	if err == nil {
		t.Fatal("expected missing source document error")
	}

	// Verify repository-backed validation error mapping constants exist.
	_ = repository.ErrEntityNotFound
	_ = repository.ErrEntityVersionConflict
}
