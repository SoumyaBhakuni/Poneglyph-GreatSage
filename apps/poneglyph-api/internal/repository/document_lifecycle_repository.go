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

func (r *DocumentRepository) QuarantineWithAudit(
	ctx context.Context,
	audits *AuditRepository,
	id bson.ObjectID,
	audit *models.AuditLog,
) (bool, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return false, fmt.Errorf("start MongoDB session: %w", err)
	}
	defer session.EndSession(ctx)

	updated := false

	_, err = session.WithTransaction(
		ctx,
		func(txCtx context.Context) (any, error) {
			updated = false
			now := time.Now().UTC()

			// Confirm that the document exists and is active.
			var document bson.M
			err := r.collection.FindOne(
				txCtx,
				bson.M{
					"_id":            id,
					"deletionStatus": "active",
				},
			).Decode(&document)

			if err != nil {
				if err == mongo.ErrNoDocuments {
					return nil, nil
				}
				return nil, fmt.Errorf("find active document: %w", err)
			}

			// Cancel its current job if it is queued or processing.
			jobCancelled := false

			if currentJobID, ok := document["currentJobId"].(bson.ObjectID); ok &&
				!currentJobID.IsZero() {

				jobResult, err := r.jobCollection.UpdateOne(
					txCtx,
					bson.M{
						"_id":        currentJobID,
						"documentId": id,
						"status": bson.M{
							"$in": []string{
								jobs.StatusQueued,
								jobs.StatusProcessing,
							},
						},
					},
					bson.M{
						"$set": bson.M{
							"status":          jobs.StatusCancelled,
							"cancelRequested": true,
							"completedAt":     now,
							"updatedAt":       now,
							"leaseOwner":      "",
							"leaseExpiresAt":  nil,
							"lastHeartbeatAt": nil,
							"nextAttemptAt":   nil,
						},
						"$inc": bson.M{
							"dispatchVersion": 1,
						},
					},
				)

				if err != nil {
					return nil, fmt.Errorf("cancel active processing job: %w", err)
				}

				jobCancelled = jobResult.ModifiedCount == 1

				if jobCancelled {
					documentID := id

					jobAudit := &models.AuditLog{
						ID:         bson.NewObjectID(),
						DocumentID: &documentID,
						Action:     "processing_job.cancelled",
						TargetType: "processing_job",
						TargetID:   currentJobID.Hex(),
						Details: bson.M{
							"reason": "document_quarantined",
						},
						CreatedAt: now,
					}

					if err := audits.Create(txCtx, jobAudit); err != nil {
						return nil, fmt.Errorf(
							"write processing job cancellation audit: %w",
							err,
						)
					}
				}
			}

			// Quarantine the document.
			setFields := bson.M{
				"deletionStatus": "quarantined",
				"deletedAt":      now,
				"updatedAt":      now,
			}

			if jobCancelled {
				setFields["processing.status"] = "cancelled"
			}

			result, err := r.collection.UpdateOne(
				txCtx,
				bson.M{
					"_id":            id,
					"deletionStatus": "active",
				},
				bson.M{
					"$set": setFields,
				},
			)

			if err != nil {
				return nil, fmt.Errorf("quarantine document: %w", err)
			}

			if result.ModifiedCount != 1 {
				return nil, nil
			}

			if err := audits.Create(txCtx, audit); err != nil {
				return nil, fmt.Errorf("write quarantine audit: %w", err)
			}

			updated = true
			return nil, nil
		},
	)

	if err != nil {
		return false, fmt.Errorf("quarantine transaction: %w", err)
	}

	return updated, nil
}

func (r *DocumentRepository) RestoreWithAudit(
	ctx context.Context,
	audits *AuditRepository,
	id bson.ObjectID,
	audit *models.AuditLog,
) (bool, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return false, fmt.Errorf("start MongoDB session: %w", err)
	}
	defer session.EndSession(ctx)

	updated := false

	_, err = session.WithTransaction(
		ctx,
		func(txCtx context.Context) (any, error) {
			updated = false

			now := time.Now().UTC()

			result, err := r.collection.UpdateOne(
				txCtx,
				bson.M{
					"_id":            id,
					"deletionStatus": "quarantined",
				},
				bson.M{
					"$set": bson.M{
						"deletionStatus": "active",
						"updatedAt":      now,
					},
					"$unset": bson.M{
						"deletedAt": "",
					},
				},
			)
			if err != nil {
				return nil, fmt.Errorf("restore document: %w", err)
			}

			if result.ModifiedCount != 1 {
				return nil, nil
			}

			if err := audits.Create(txCtx, audit); err != nil {
				return nil, fmt.Errorf("write restoration audit: %w", err)
			}

			updated = true
			return nil, nil
		},
	)

	if err != nil {
		return false, fmt.Errorf("restore transaction: %w", err)
	}

	return updated, nil
}
