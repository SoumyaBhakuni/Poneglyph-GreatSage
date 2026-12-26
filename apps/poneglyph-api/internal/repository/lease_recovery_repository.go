package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"poneglyph-api/internal/jobs"
	"poneglyph-api/internal/models"
)

// RecoverExpiredLeases recovers processing jobs whose worker lease has expired.
// Each job is recovered in its own transaction.
func (r *ProcessingJobRepository) RecoverExpiredLeases(
	ctx context.Context,
	limit int64,
) (int64, error) {
	if limit <= 0 {
		limit = 50
	}

	now := time.Now().UTC()

	cursor, err := r.jobCol.Find(
		ctx,
		bson.M{
			"status":         jobs.StatusProcessing,
			"leaseExpiresAt": bson.M{"$lte": now},
		},
		options.Find().
			SetSort(bson.D{
				{Key: "leaseExpiresAt", Value: 1},
			}).
			SetLimit(limit),
	)
	if err != nil {
		return 0, fmt.Errorf("find expired processing leases: %w", err)
	}
	defer cursor.Close(ctx)

	var expiredJobs []models.ProcessingJob
	if err := cursor.All(ctx, &expiredJobs); err != nil {
		return 0, fmt.Errorf("decode expired processing jobs: %w", err)
	}

	var recovered int64

	for _, candidate := range expiredJobs {
		if err := ctx.Err(); err != nil {
			return recovered, err
		}

		didRecover, err := r.recoverOneExpiredLease(ctx, candidate.ID)
		if err != nil {
			return recovered, fmt.Errorf(
				"recover expired job %s: %w",
				candidate.ID.Hex(),
				err,
			)
		}

		if didRecover {
			recovered++
		}
	}

	return recovered, nil
}

func (r *ProcessingJobRepository) recoverOneExpiredLease(
	ctx context.Context,
	jobID bson.ObjectID,
) (bool, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return false, fmt.Errorf("start recovery transaction: %w", err)
	}
	defer session.EndSession(ctx)

	recovered := false

	_, err = session.WithTransaction(
		ctx,
		func(txCtx context.Context) (any, error) {
			recovered = false
			now := time.Now().UTC()

			var job models.ProcessingJob
			err := r.jobCol.FindOne(
				txCtx,
				bson.M{
					"_id":            jobID,
					"status":         jobs.StatusProcessing,
					"leaseExpiresAt": bson.M{"$lte": now},
				},
			).Decode(&job)

			if err != nil {
				if err == mongo.ErrNoDocuments {
					return nil, nil
				}
				return nil, fmt.Errorf("load expired job: %w", err)
			}

			if len(job.AttemptHistory) == 0 {
				return nil, fmt.Errorf("expired job has no attempt history")
			}

			last := &job.AttemptHistory[len(job.AttemptHistory)-1]
			if last.Status != jobs.AttemptProcessing {
				return nil, fmt.Errorf("expired job has no active attempt")
			}

			last.FinishedAt = &now
			last.Status = jobs.AttemptFailed
			last.ErrorCode = "worker_lease_expired"
			last.ErrorMessage = "Worker lease expired before the attempt completed"

			job.FailureReason = last.ErrorMessage
			job.UpdatedAt = now
			job.LeaseOwner = ""
			job.LeaseTokenHash = ""
			job.LeaseExpiresAt = nil
			job.LastHeartbeatAt = nil
			job.DispatchVersion++

			// Determine whether this job still owns an active document.
			var document models.Document
			documentErr := r.documentCol.FindOne(
				txCtx,
				bson.M{"_id": job.DocumentID},
			).Decode(&document)

			staleReason := ""

			if documentErr == mongo.ErrNoDocuments {
				staleReason = "document_missing"
			} else if documentErr != nil {
				return nil, fmt.Errorf("load job document: %w", documentErr)
			} else if document.DeletionStatus != "active" {
				staleReason = "document_not_active"
			} else if document.CurrentJobID == nil ||
				*document.CurrentJobID != job.ID {
				staleReason = "job_superseded"
			}

			var action string

			if staleReason != "" {
				// This job no longer owns an active document.
				// Cancel it without touching the document or scheduling a retry.
				job.Status = jobs.StatusCancelled
				job.CancelRequested = true
				job.CompletedAt = &now
				job.NextAttemptAt = nil

				action = "processing_job.cancelled"
			} else {
				// Normal expired-lease recovery.
				if job.Attempt < job.MaxAttempts {
					next := now.Add(retryDelay(job.Attempt))

					job.Status = jobs.StatusQueued
					job.NextAttemptAt = &next
					job.CompletedAt = nil

					action = "processing_job.retry_scheduled"
				} else {
					job.Status = jobs.StatusDeadLettered
					job.NextAttemptAt = nil
					job.CompletedAt = &now

					action = "processing_job.dead_lettered"
				}
			}

			jobResult, err := r.jobCol.UpdateOne(
				txCtx,
				bson.M{
					"_id":            job.ID,
					"status":         jobs.StatusProcessing,
					"leaseExpiresAt": bson.M{"$lte": now},
				},
				bson.M{
					"$set": bson.M{
						"status":          job.Status,
						"attemptHistory":  job.AttemptHistory,
						"failureReason":   job.FailureReason,
						"completedAt":     job.CompletedAt,
						"updatedAt":       now,
						"nextAttemptAt":   job.NextAttemptAt,
						"dispatchVersion": job.DispatchVersion,
						"cancelRequested": job.CancelRequested,
						"leaseOwner":      "",
						"leaseTokenHash":  "",
						"leaseExpiresAt":  nil,
						"lastHeartbeatAt": nil,
					},
				},
			)
			if err != nil {
				return nil, fmt.Errorf("update expired job: %w", err)
			}

			if jobResult.ModifiedCount != 1 {
				return nil, nil
			}

			if staleReason == "" {
				var documentStatus string
				var terminalReason string

				if job.Status == jobs.StatusQueued {
					documentStatus = "queued"
				} else {
					documentStatus = "failed"
					terminalReason = "retries_exhausted"
				}

				documentResult, err := r.documentCol.UpdateOne(
					txCtx,
					bson.M{
						"_id":            job.DocumentID,
						"currentJobId":   job.ID,
						"deletionStatus": "active",
					},
					bson.M{
						"$set": bson.M{
							"processing.status":         documentStatus,
							"processing.terminalReason": terminalReason,
							"updatedAt":                 now,
						},
					},
				)
				if err != nil {
					return nil, fmt.Errorf(
						"update document processing state: %w",
						err,
					)
				}

				if documentResult.MatchedCount != 1 {
					return nil, fmt.Errorf(
						"document changed during lease recovery",
					)
				}
			}

			details := bson.M{
				"attempt":         job.Attempt,
				"status":          job.Status,
				"errorCode":       "worker_lease_expired",
				"dispatchVersion": job.DispatchVersion,
			}

			if staleReason != "" {
				details["reason"] = staleReason
			} else {
				details["nextAttemptAt"] = job.NextAttemptAt
			}

			if err := r.writeAudit(
				txCtx,
				job.DocumentID,
				action,
				job.ID,
				details,
			); err != nil {
				return nil, fmt.Errorf("write lease recovery audit: %w", err)
			}

			if job.Status == jobs.StatusQueued {
				if err := r.writeDispatchEvent(
					txCtx,
					&job,
					"processing.job_retry_requested",
					job.NextAttemptAt,
				); err != nil {
					return nil, fmt.Errorf(
						"create recovery dispatch event: %w",
						err,
					)
				}
			}

			recovered = true
			return nil, nil
		},
	)

	if err != nil {
		return false, fmt.Errorf("lease recovery transaction: %w", err)
	}

	return recovered, nil
}
