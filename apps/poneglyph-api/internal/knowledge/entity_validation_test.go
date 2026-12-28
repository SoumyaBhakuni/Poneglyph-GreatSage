package knowledge

import (
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
)

func TestValidateEntityType(t *testing.T) {
	for _, valid := range []string{"person", "COMPANY", "organisation", "government_entity", "address"} {
		if err := ValidateEntityType(valid); err != nil {
			t.Fatalf("expected %q to be valid, got %v", valid, err)
		}
	}

	err := ValidateEntityType("spaceship")
	if !errors.Is(err, ErrInvalidEntityType) {
		t.Fatalf("expected ErrInvalidEntityType, got %v", err)
	}
}

func TestValidateCanonicalName(t *testing.T) {
	if err := ValidateCanonicalName("Valid Name"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := ValidateCanonicalName("   "); !errors.Is(err, ErrInvalidCanonicalName) {
		t.Fatalf("expected ErrInvalidCanonicalName, got %v", err)
	}
}

func TestValidateEntityStatusTransition(t *testing.T) {
	if err := ValidateEntityStatusTransition(models.EntityStatusActive, models.EntityStatusArchived); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := ValidateEntityStatusTransition(models.EntityStatusMerged, models.EntityStatusActive); !errors.Is(err, ErrInvalidStatusTransition) {
		t.Fatalf("expected ErrInvalidStatusTransition from merged, got %v", err)
	}
}

func TestValidateEvidenceRefs(t *testing.T) {
	page := 1
	valid := []models.KnowledgeEvidence{
		{
			SourceDocumentID: bson.NewObjectID(),
			PageNumber:       &page,
			RecordedAt:       time.Now().UTC(),
		},
	}
	if err := ValidateEvidenceRefs(valid); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	badPage := 0
	invalid := []models.KnowledgeEvidence{
		{
			SourceDocumentID: bson.NewObjectID(),
			PageNumber:       &badPage,
		},
	}
	if err := ValidateEvidenceRefs(invalid); !errors.Is(err, ErrInvalidEvidence) {
		t.Fatalf("expected ErrInvalidEvidence, got %v", err)
	}
}

func TestValidateEntityAttributes(t *testing.T) {
	if err := ValidateEntityAttributes("company", bson.M{"registrationNumber": "ABC-123"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := ValidateEntityAttributes("company", bson.M{"registrationNumber": ""}); !errors.Is(err, ErrInvalidAttributeValue) {
		t.Fatalf("expected ErrInvalidAttributeValue, got %v", err)
	}
}
