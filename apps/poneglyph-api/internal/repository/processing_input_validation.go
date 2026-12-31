package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"poneglyph-api/internal/jobs"
	"poneglyph-api/internal/models"
)

// ValidateProcessingInput verifies that the worker still owns the active,
// unexpired lease for the exact job dispatch it is attempting to process.
//
// This method intentionally validates both the job and its document. A valid
// job ID alone is not sufficient because a document may have been assigned a
// newer job or the job may have been cancelled/superseded.
func (r *ProcessingJobRepository) ValidateProcessingInput(
	ctx context.Context,
	documentID bson.ObjectID,
	jobID bson.ObjectID,
	dispatchVersion int64,
	worker string,
	leaseToken string,
) (*models.ProcessingJob, *models.Document, error) {
	if documentID.IsZero() {
		return nil, nil, fmt.Errorf("document id is required")
	}
	if jobID.IsZero() {
		return nil, nil, fmt.Errorf("job id is required")
	}
	if dispatchVersion <= 0 {
		return nil, nil, fmt.Errorf("dispatch version must be positive")
	}
	if worker == "" || leaseToken == "" {
		return nil, nil, fmt.Errorf("worker and lease token are required")
	}

	now := time.Now().UTC()

	var job models.ProcessingJob
	if err := r.jobCol.FindOne(ctx, bson.M{
		"_id":             jobID,
		"documentId":      documentID,
		"status":          jobs.StatusProcessing,
		"dispatchVersion": dispatchVersion,
		"cancelRequested": false,
		"leaseOwner":      worker,
		"leaseTokenHash":  hashLeaseToken(leaseToken),
		"leaseExpiresAt":  bson.M{"$gt": now},
	}).Decode(&job); err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil, fmt.Errorf(
				"processing input rejected: job, dispatch, or worker lease is no longer valid",
			)
		}
		return nil, nil, fmt.Errorf("validate processing job: %w", err)
	}

	var document models.Document
	if err := r.documentCol.FindOne(ctx, bson.M{
		"_id":            documentID,
		"currentJobId":   jobID,
		"deletionStatus": "active",
	}).Decode(&document); err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil, fmt.Errorf(
				"processing input rejected: document is unavailable or job is no longer current",
			)
		}
		return nil, nil, fmt.Errorf("validate processing document: %w", err)
	}

	return &job, &document, nil
}
