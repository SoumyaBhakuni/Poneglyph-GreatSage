package repository

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
)

func TestKnowledgeHistoryRepositoryNilEntryRejected(t *testing.T) {
	repo := NewKnowledgeHistoryRepository(nil)
	if err := repo.Create(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil history entry")
	}

	err := repo.Create(context.Background(), &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   bson.NewObjectID(),
	})
	if err == nil {
		t.Fatal("expected error for missing action")
	}
}
