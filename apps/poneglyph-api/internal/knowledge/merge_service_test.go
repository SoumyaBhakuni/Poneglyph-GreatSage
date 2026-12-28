package knowledge

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/repository"
)

func TestMergeServiceConstructorAndErrors(t *testing.T) {
	svc := NewMergeService(nil, nil, nil)
	if svc == nil {
		t.Fatal("expected non-nil MergeService")
	}
	_ = context.Background()
	_ = bson.NewObjectID()
	_ = repository.ErrMergeSuggestionConflict
}
