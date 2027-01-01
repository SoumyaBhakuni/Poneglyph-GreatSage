package repository

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"poneglyph-api/internal/models"
)

type ExtractionResultRepository struct {
	results *mongo.Collection
}

type UpsertCanonicalExtractionInput struct {
	DocumentID          bson.ObjectID
	JobID               bson.ObjectID
	ProcessingRunID     string
	WorkerID            string
	DocumentType        string
	SchemaVersion       string
	ModelVersion        string
	PromptVersion       string
	OriginalAIOutput    bson.M
	Evidence            []models.ExtractionEvidence
	Status              string
	EligibleForTraining bool
	OccurredAt          time.Time
}

func NewExtractionResultRepository(db *mongo.Database) *ExtractionResultRepository {
	return &ExtractionResultRepository{
		results: db.Collection("extraction_results"),
	}
}

// UpsertFromCompletedEvent creates a new versioned extraction result for a
// completed job/run without ever overwriting corrected or approved data.
func (r *ExtractionResultRepository) UpsertFromCompletedEvent(
	ctx context.Context,
	input UpsertCanonicalExtractionInput,
) (models.ExtractionResult, error) {
	if input.DocumentID == bson.NilObjectID {
		return models.ExtractionResult{}, fmt.Errorf("documentId is required")
	}
	if input.JobID == bson.NilObjectID {
		return models.ExtractionResult{}, fmt.Errorf("jobId is required")
	}
	if strings.TrimSpace(input.ProcessingRunID) == "" {
		return models.ExtractionResult{}, fmt.Errorf("processingRunId is required")
	}
	if input.OriginalAIOutput == nil {
		return models.ExtractionResult{}, fmt.Errorf("originalAiOutput is required")
	}

	// Idempotency check by (jobId, processingRunId) so redeliveries do not
	// allocate a new version or mutate existing records.
	var existing models.ExtractionResult
	err := r.results.FindOne(ctx, bson.M{
		"jobId":           input.JobID,
		"processingRunId": input.ProcessingRunID,
	}).Decode(&existing)
	if err == nil {
		return existing, nil
	}
	if err != mongo.ErrNoDocuments {
		return models.ExtractionResult{}, fmt.Errorf("lookup existing extraction result: %w", err)
	}

	nextVersion, err := r.nextVersion(ctx, input.DocumentID)
	if err != nil {
		return models.ExtractionResult{}, err
	}

	now := input.OccurredAt
	if now.IsZero() {
		now = time.Now().UTC()
	}

	status := strings.TrimSpace(input.Status)
	if status == "" {
		status = "pending_review"
	}

	doc := bson.M{
		"documentId":          input.DocumentID,
		"jobId":               input.JobID,
		"processingRunId":     input.ProcessingRunID,
		"workerId":            input.WorkerID,
		"version":             nextVersion,
		"documentType":        input.DocumentType,
		"schemaVersion":       input.SchemaVersion,
		"modelVersion":        input.ModelVersion,
		"promptVersion":       input.PromptVersion,
		"originalAiOutput":    input.OriginalAIOutput,
		"evidence":            input.Evidence,
		"status":              status,
		"eligibleForTraining": input.EligibleForTraining,
		"createdAt":           now,
		"updatedAt":           now,
	}

	res, err := r.results.InsertOne(ctx, doc)
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			var raced models.ExtractionResult
			if lookupErr := r.results.FindOne(ctx, bson.M{
				"jobId":           input.JobID,
				"processingRunId": input.ProcessingRunID,
			}).Decode(&raced); lookupErr == nil {
				return raced, nil
			}
		}
		return models.ExtractionResult{}, fmt.Errorf("insert extraction result: %w", err)
	}

	var inserted models.ExtractionResult
	if err := r.results.FindOne(ctx, bson.M{"_id": res.InsertedID}).Decode(&inserted); err != nil {
		return models.ExtractionResult{}, fmt.Errorf("load inserted extraction result: %w", err)
	}
	return inserted, nil
}

func (r *ExtractionResultRepository) GetByID(ctx context.Context, id bson.ObjectID) (models.ExtractionResult, error) {
	var out models.ExtractionResult
	if err := r.results.FindOne(ctx, bson.M{"_id": id}).Decode(&out); err != nil {
		return models.ExtractionResult{}, err
	}
	return out, nil
}

func (r *ExtractionResultRepository) GetLatestByDocument(ctx context.Context, documentID bson.ObjectID) (models.ExtractionResult, error) {
	var out models.ExtractionResult
	opts := options.FindOne().SetSort(bson.D{{Key: "version", Value: -1}})
	if err := r.results.FindOne(ctx, bson.M{"documentId": documentID}, opts).Decode(&out); err != nil {
		return models.ExtractionResult{}, err
	}
	return out, nil
}

func (r *ExtractionResultRepository) nextVersion(ctx context.Context, documentID bson.ObjectID) (int, error) {
	var latest models.ExtractionResult
	opts := options.FindOne().SetSort(bson.D{{Key: "version", Value: -1}})
	err := r.results.FindOne(ctx, bson.M{"documentId": documentID}, opts).Decode(&latest)
	if err == mongo.ErrNoDocuments {
		return 1, nil
	}
	if err != nil {
		return 0, fmt.Errorf("determine next extraction result version: %w", err)
	}
	return latest.Version + 1, nil
}
