package repository

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestExtractionResultRepository_UpsertValidation(t *testing.T) {
	repo := &ExtractionResultRepository{}
	ctx := context.Background()

	validDocID := bson.NewObjectID()
	validJobID := bson.NewObjectID()

	cases := []struct {
		name    string
		input   UpsertCanonicalExtractionInput
		wantErr string
	}{
		{
			name: "missing documentId",
			input: UpsertCanonicalExtractionInput{
				JobID:            validJobID,
				ProcessingRunID:  "run-1",
				OriginalAIOutput: bson.M{"field": "value"},
			},
			wantErr: "documentId is required",
		},
		{
			name: "missing jobId",
			input: UpsertCanonicalExtractionInput{
				DocumentID:       validDocID,
				ProcessingRunID:  "run-1",
				OriginalAIOutput: bson.M{"field": "value"},
			},
			wantErr: "jobId is required",
		},
		{
			name: "missing processingRunId",
			input: UpsertCanonicalExtractionInput{
				DocumentID:       validDocID,
				JobID:            validJobID,
				ProcessingRunID:  "   ",
				OriginalAIOutput: bson.M{"field": "value"},
			},
			wantErr: "processingRunId is required",
		},
		{
			name: "missing originalAiOutput",
			input: UpsertCanonicalExtractionInput{
				DocumentID:      validDocID,
				JobID:           validJobID,
				ProcessingRunID: "run-1",
			},
			wantErr: "originalAiOutput is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.input.OccurredAt = time.Now().UTC()
			_, err := repo.UpsertFromCompletedEvent(ctx, tc.input)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErr, err.Error())
			}
		})
	}
}
