package knowledge

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
)

func TestOrderEntityPairAndEvidenceHash(t *testing.T) {
	id1 := bson.NewObjectID()
	id2 := bson.NewObjectID()

	a1, b1 := orderEntityPair(id1, id2)
	a2, b2 := orderEntityPair(id2, id1)
	if a1 != a2 || b1 != b2 {
		t.Fatalf("expected deterministic pair ordering, got (%s,%s) vs (%s,%s)", a1.Hex(), b1.Hex(), a2.Hex(), b2.Hex())
	}

	docID := bson.NewObjectID()
	page := 2
	refsA := []models.KnowledgeEvidence{
		{SourceDocumentID: docID, FieldPath: "supplier.name", PageNumber: &page},
	}
	refsB := []models.KnowledgeEvidence{
		{SourceDocumentID: docID, FieldPath: "supplier.name", PageNumber: &page},
	}
	if ComputePairEvidenceHash(id1, id2, refsA) != ComputePairEvidenceHash(id2, id1, refsB) {
		t.Fatal("expected identical evidence hashes regardless of pair order")
	}
}

func TestResolutionServiceInvalidDecisionStatus(t *testing.T) {
	svc := NewResolutionService(nil, nil)
	_, err := svc.DecideCandidate(context.Background(), bson.NewObjectID(), "auto_merged", "nope", "tester")
	if err == nil {
		t.Fatal("expected error for invalid candidate decision status")
	}
}
