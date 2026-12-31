package repository

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"poneglyph-api/internal/jobs"
	"poneglyph-api/internal/models"
)

type ExtractionResultEventRepository struct {
	events      *mongo.Collection
	jobCol      *mongo.Collection
	documentCol *mongo.Collection
}

type ResultEventInput struct {
	EventID       string
	EventType     string
	SchemaVersion string
	Source        string
	CorrelationID string
	OccurredAt    time.Time
	Payload       bson.M
}

func NewExtractionResultEventRepository(
	db *mongo.Database,
) *ExtractionResultEventRepository {
	return &ExtractionResultEventRepository{
		events:      db.Collection("extraction_result_events"),
		jobCol:      db.Collection("processing_jobs"),
		documentCol: db.Collection("documents"),
	}
}

// Persist validates the job/document identity and stores the full result event.
// Duplicate event IDs are treated as successful idempotent delivery.
func (r *ExtractionResultEventRepository) Persist(
	ctx context.Context,
	input ResultEventInput,
) (bool, error) {
	if strings.TrimSpace(input.EventID) == "" {
		return false, fmt.Errorf("eventId is required")
	}
	if input.EventType != "extraction.completed" &&
		input.EventType != "extraction.failed" {
		return false, fmt.Errorf("unsupported result event type %q", input.EventType)
	}
	if input.Payload == nil {
		return false, fmt.Errorf("result payload is required")
	}

	jobID, err := bson.ObjectIDFromHex(stringValue(input.Payload["jobId"]))
	if err != nil {
		return false, fmt.Errorf("result payload has invalid jobId")
	}
	documentID, err := bson.ObjectIDFromHex(stringValue(input.Payload["documentId"]))
	if err != nil {
		return false, fmt.Errorf("result payload has invalid documentId")
	}

	dispatchVersion := int64Value(input.Payload["dispatchVersion"])
	attempt := int64Value(input.Payload["attempt"])
	workerID := strings.TrimSpace(stringValue(input.Payload["workerId"]))
	runID := strings.TrimSpace(stringValue(input.Payload["processingRunId"]))

	if dispatchVersion <= 0 || attempt <= 0 || workerID == "" || runID == "" {
		return false, fmt.Errorf("result payload has invalid dispatch identity")
	}

	var job models.ProcessingJob
	if err := r.jobCol.FindOne(ctx, bson.M{
		"_id":             jobID,
		"documentId":      documentID,
		"dispatchVersion": dispatchVersion,
		"attempt":         int(attempt),
	}).Decode(&job); err != nil {
		if err == mongo.ErrNoDocuments {
			// A stale result must never be persisted over a newer dispatch.
			return false, fmt.Errorf("stale result: processing job identity does not match")
		}
		return false, fmt.Errorf("load processing job for result: %w", err)
	}

	var document models.Document
	if err := r.documentCol.FindOne(ctx, bson.M{
		"_id":          documentID,
		"currentJobId": jobID,
	}).Decode(&document); err != nil {
		if err == mongo.ErrNoDocuments {
			return false, fmt.Errorf("stale result: document no longer points to this job")
		}
		return false, fmt.Errorf("load document for result: %w", err)
	}

	// The job can be processing, succeeded, failed, or queued for a retry.
	// The exact attempt and dispatch version above provide the fencing check.
	switch job.Status {
	case jobs.StatusProcessing,
		jobs.StatusSucceeded,
		jobs.StatusFailed,
		jobs.StatusQueued,
		jobs.StatusDeadLettered:
	default:
		return false, fmt.Errorf("result rejected for job status %q", job.Status)
	}

	record := bson.M{
		"eventId":         input.EventID,
		"eventType":       input.EventType,
		"schemaVersion":   input.SchemaVersion,
		"source":          input.Source,
		"correlationId":   input.CorrelationID,
		"occurredAt":      input.OccurredAt,
		"jobId":           jobID,
		"documentId":      documentID,
		"dispatchVersion": dispatchVersion,
		"attempt":         attempt,
		"workerId":        workerID,
		"processingRunId": runID,
		"payload":         input.Payload,
		"receivedAt":      time.Now().UTC(),
	}

	_, err = r.events.InsertOne(ctx, record)
	if err == nil {
		return false, nil
	}

	if mongo.IsDuplicateKeyError(err) {
		return true, nil
	}

	return false, fmt.Errorf("persist extraction result event: %w", err)
}

func stringValue(value any) string {
	if value == nil {
		return ""
	}
	if result, ok := value.(string); ok {
		return result
	}
	return fmt.Sprint(value)
}

func int64Value(value any) int64 {
	switch number := value.(type) {
	case int:
		return int64(number)
	case int32:
		return int64(number)
	case int64:
		return number
	case float64:
		return int64(number)
	default:
		return 0
	}
}
