package repository

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestExtractionResultEventRepository_PersistValidation(t *testing.T) {
	repo := &ExtractionResultEventRepository{}
	ctx := context.Background()

	cases := []struct {
		name    string
		input   ResultEventInput
		wantErr string
	}{
		{
			name: "missing eventId",
			input: ResultEventInput{
				EventID:   "  ",
				EventType: "extraction.completed",
				Payload:   bson.M{},
			},
			wantErr: "eventId is required",
		},
		{
			name: "unsupported eventType",
			input: ResultEventInput{
				EventID:   "evt-1",
				EventType: "extraction.unknown",
				Payload:   bson.M{},
			},
			wantErr: "unsupported result event type",
		},
		{
			name: "nil payload",
			input: ResultEventInput{
				EventID:   "evt-2",
				EventType: "extraction.completed",
				Payload:   nil,
			},
			wantErr: "result payload is required",
		},
		{
			name: "invalid jobId",
			input: ResultEventInput{
				EventID:    "evt-3",
				EventType:  "extraction.completed",
				OccurredAt: time.Now().UTC(),
				Payload: bson.M{
					"jobId":           "not-an-objectid",
					"documentId":      bson.NewObjectID().Hex(),
					"dispatchVersion": int64(1),
					"attempt":         int64(1),
					"workerId":        "worker-1",
					"processingRunId": "run-1",
				},
			},
			wantErr: "invalid jobId",
		},
		{
			name: "invalid dispatch identity",
			input: ResultEventInput{
				EventID:    "evt-4",
				EventType:  "extraction.failed",
				OccurredAt: time.Now().UTC(),
				Payload: bson.M{
					"jobId":           bson.NewObjectID().Hex(),
					"documentId":      bson.NewObjectID().Hex(),
					"dispatchVersion": int64(0),
					"attempt":         int64(1),
					"workerId":        "",
					"processingRunId": "",
				},
			},
			wantErr: "invalid dispatch identity",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := repo.Persist(ctx, tc.input)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErr, err.Error())
			}
		})
	}
}
