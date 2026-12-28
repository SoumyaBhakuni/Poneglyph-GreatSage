package knowledge

import (
	"context"
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
)

func TestRelationshipServiceValidationGuards(t *testing.T) {
	ctx := context.Background()
	svc := NewRelationshipService(nil, nil, nil)

	a := bson.NewObjectID()
	_, err := svc.CreateRelationship(ctx, CreateRelationshipInput{
		FromEntityID:     a,
		ToEntityID:       a,
		RelationshipType: "owns",
	})
	if !errors.Is(err, ErrSelfRelationship) {
		t.Fatalf("expected ErrSelfRelationship, got %v", err)
	}

	b := bson.NewObjectID()
	_, err = svc.CreateRelationship(ctx, CreateRelationshipInput{
		FromEntityID:     a,
		ToEntityID:       b,
		RelationshipType: "",
	})
	if !errors.Is(err, ErrInvalidRelationshipType) {
		t.Fatalf("expected ErrInvalidRelationshipType, got %v", err)
	}

	_, err = svc.CreateRelationship(ctx, CreateRelationshipInput{
		FromEntityID:     a,
		ToEntityID:       b,
		RelationshipType: "owns",
		Provenance:       models.KnowledgeProvenance{Origin: models.KnowledgeOriginAISuggestion},
	})
	if !errors.Is(err, ErrRelationshipEvidenceReq) {
		t.Fatalf("expected ErrRelationshipEvidenceReq, got %v", err)
	}
}

func TestRelationshipServiceLockedCheck(t *testing.T) {
	rel := &models.Relationship{
		Attributes: bson.M{"locked": true},
	}
	if !isRelationshipLocked(rel) {
		t.Fatal("expected relationship to be locked")
	}
	if isRelationshipLocked(&models.Relationship{Attributes: bson.M{"locked": false}}) {
		t.Fatal("expected relationship to be unlocked")
	}
	_ = repository.ErrRelationshipLocked
}
