package repository

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"poneglyph-api/internal/jobs"
	"poneglyph-api/internal/models"
)

type ProcessingJobRepository struct {
	client      *mongo.Client
	database    *mongo.Database
	jobCol      *mongo.Collection
	documentCol *mongo.Collection
	auditCol    *mongo.Collection
}

func NewProcessingJobRepository(
	db *mongo.Database,
	client *mongo.Client,
) *ProcessingJobRepository {
	return &ProcessingJobRepository{
		client:      client,
		database:    db,
		jobCol:      db.Collection("processing_jobs"),
		documentCol: db.Collection("documents"),
		auditCol:    db.Collection("audit_logs"),
	}
}

func (r *ProcessingJobRepository) writeAudit(
	ctx context.Context,
	documentID bson.ObjectID,
	action string,
	jobID bson.ObjectID,
	details bson.M,
) error {
	id := documentID

	_, err := r.auditCol.InsertOne(ctx, &models.AuditLog{
		ID:         bson.NewObjectID(),
		DocumentID: &id,
		Action:     action,
		TargetType: "processing_job",
		TargetID:   jobID.Hex(),
		Details:    details,
		CreatedAt:  time.Now().UTC(),
	})
	return err
}

func (r *ProcessingJobRepository) CreateInitialWithDocument(
	ctx context.Context,
	document *models.Document,
	job *models.ProcessingJob,
	documentAudit *models.AuditLog,
) error {
	session, err := r.client.StartSession()
	if err != nil {
		return fmt.Errorf("start session: %w", err)
	}
	defer session.EndSession(ctx)

	_, err = session.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		if _, err := r.documentCol.InsertOne(txCtx, document); err != nil {
			return nil, fmt.Errorf("insert document: %w", err)
		}

		if _, err := r.jobCol.InsertOne(txCtx, job); err != nil {
			return nil, fmt.Errorf("insert initial processing job: %w", err)
		}

		if _, err := r.auditCol.InsertOne(txCtx, documentAudit); err != nil {
			return nil, fmt.Errorf("insert document audit: %w", err)
		}

		if err := r.writeAudit(
			txCtx,
			document.ID,
			"processing_job.created",
			job.ID,
			bson.M{"status": job.Status, "attempt": 0},
		); err != nil {
			return nil, fmt.Errorf("insert job audit: %w", err)
		}

		if err := r.writeDispatchEvent(
			txCtx,
			job,
			"processing.job_requested",
			nil,
		); err != nil {
			return nil, fmt.Errorf("insert initial dispatch event: %w", err)
		}

		return nil, nil
	})
	if err != nil {
		return fmt.Errorf("create document and initial job transaction: %w", err)
	}
	return nil
}

func (r *ProcessingJobRepository) FindByID(
	ctx context.Context,
	id bson.ObjectID,
) (*models.ProcessingJob, error) {
	var job models.ProcessingJob
	err := r.jobCol.FindOne(ctx, bson.M{"_id": id}).Decode(&job)
	if err == mongo.ErrNoDocuments {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find processing job: %w", err)
	}
	return &job, nil
}

func (r *ProcessingJobRepository) List(
	ctx context.Context,
	status string,
	documentID *bson.ObjectID,
	skip, limit int64,
) ([]models.ProcessingJob, int64, error) {
	filter := bson.M{}
	if status != "" {
		filter["status"] = status
	}
	if documentID != nil {
		filter["documentId"] = *documentID
	}

	total, err := r.jobCol.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, fmt.Errorf("count processing jobs: %w", err)
	}

	cursor, err := r.jobCol.Find(
		ctx,
		filter,
		options.Find().
			SetSort(bson.D{{Key: "createdAt", Value: -1}}).
			SetSkip(skip).
			SetLimit(limit),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("list processing jobs: %w", err)
	}
	defer cursor.Close(ctx)

	var result []models.ProcessingJob
	if err := cursor.All(ctx, &result); err != nil {
		return nil, 0, fmt.Errorf("decode processing jobs: %w", err)
	}
	if result == nil {
		result = []models.ProcessingJob{}
	}
	return result, total, nil
}

func (r *ProcessingJobRepository) Start(
	ctx context.Context,
	id bson.ObjectID,
	worker string,
	expectedVersion int64,
) (*models.ProcessingJob, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return nil, err
	}
	defer session.EndSession(ctx)

	var started *models.ProcessingJob

	_, err = session.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		var job models.ProcessingJob
		if err := r.jobCol.FindOne(
			txCtx,
			bson.M{"_id": id},
		).Decode(&job); err != nil {
			return nil, err
		}

		if job.Status != jobs.StatusQueued || job.CancelRequested {
			return nil, fmt.Errorf("job is not eligible to start")
		}

		if job.NextAttemptAt != nil &&
			time.Now().UTC().Before(*job.NextAttemptAt) {
			return nil, fmt.Errorf("retry is not due yet")
		}

		if job.DispatchVersion != expectedVersion {
			return nil, fmt.Errorf("stale dispatch version")
		}

		if job.Attempt >= job.MaxAttempts {
			return nil, fmt.Errorf("maximum attempts already reached")
		}

		// Confirm that this is still the document's active job.
		var document models.Document
		err := r.documentCol.FindOne(
			txCtx,
			bson.M{
				"_id":            job.DocumentID,
				"currentJobId":   id,
				"deletionStatus": "active",
			},
		).Decode(&document)

		if err != nil {
			if err == mongo.ErrNoDocuments {
				return nil, fmt.Errorf("document is unavailable or job is no longer current")
			}
			return nil, err
		}

		now := time.Now().UTC()
		attemptNumber := job.Attempt + 1
		leaseExpiry := now.Add(15 * time.Minute)

		rawToken, tokenHash, err := generateLeaseToken()
		if err != nil {
			return nil, err
		}

		job.Status = jobs.StatusProcessing
		job.Attempt = attemptNumber
		job.StartedAt = &now
		job.CompletedAt = nil
		job.UpdatedAt = now
		job.LeaseOwner = worker
		job.LeaseTokenHash = tokenHash
		job.LeaseToken = rawToken
		job.LeaseExpiresAt = &leaseExpiry
		job.LastHeartbeatAt = &now
		job.NextAttemptAt = nil

		job.AttemptHistory = append(job.AttemptHistory, models.JobAttempt{
			Attempt:   attemptNumber,
			StartedAt: now,
			Status:    jobs.AttemptProcessing,
		})

		result, err := r.jobCol.UpdateOne(
			txCtx,
			bson.M{
				"_id":             id,
				"status":          jobs.StatusQueued,
				"dispatchVersion": expectedVersion,
				"cancelRequested": false,
			},
			bson.M{"$set": bson.M{
				"status":          job.Status,
				"attempt":         job.Attempt,
				"startedAt":       now,
				"completedAt":     nil,
				"updatedAt":       now,
				"leaseOwner":      worker,
				"leaseTokenHash":  tokenHash,
				"leaseExpiresAt":  leaseExpiry,
				"lastHeartbeatAt": now,
				"nextAttemptAt":   nil,
				"attemptHistory":  job.AttemptHistory,
			}},
		)
		if err != nil {
			return nil, err
		}
		if result.ModifiedCount != 1 {
			return nil, fmt.Errorf("job changed before start")
		}

		docResult, err := r.documentCol.UpdateOne(
			txCtx,
			bson.M{
				"_id":            job.DocumentID,
				"currentJobId":   id,
				"deletionStatus": "active",
			},
			bson.M{"$set": bson.M{
				"processing.status": "processing",
				"updatedAt":         now,
			}},
		)
		if err != nil {
			return nil, err
		}
		if docResult.MatchedCount != 1 {
			return nil, fmt.Errorf("document is no longer eligible for processing")
		}

		if err := r.writeAudit(
			txCtx,
			job.DocumentID,
			"processing_job.started",
			id,
			bson.M{
				"attempt": attemptNumber,
				"worker":  worker,
			},
		); err != nil {
			return nil, err
		}

		started = &job
		return nil, nil
	})

	if err != nil {
		return nil, fmt.Errorf("start job transaction: %w", err)
	}

	return started, nil
}

func (r *ProcessingJobRepository) Heartbeat(
	ctx context.Context,
	id bson.ObjectID,
	worker string,
	leaseToken string,
) error {
	if worker == "" || leaseToken == "" {
		return fmt.Errorf("worker and lease token are required")
	}

	now := time.Now().UTC()
	expiry := now.Add(15 * time.Minute)

	tokenHash := hashLeaseToken(leaseToken)

	result, err := r.jobCol.UpdateOne(
		ctx,
		bson.M{
			"_id":             id,
			"status":          jobs.StatusProcessing,
			"leaseOwner":      worker,
			"leaseTokenHash":  tokenHash,
			"leaseExpiresAt":  bson.M{"$gt": now},
			"cancelRequested": false,
		},
		bson.M{
			"$set": bson.M{
				"lastHeartbeatAt": now,
				"leaseExpiresAt":  expiry,
				"updatedAt":       now,
			},
		},
	)
	if err != nil {
		return fmt.Errorf("renew processing job lease: %w", err)
	}

	if result.MatchedCount != 1 {
		return fmt.Errorf(
			"lease rejected: token is invalid, expired, or no longer belongs to this worker",
		)
	}

	return nil
}

func (r *ProcessingJobRepository) Complete(
	ctx context.Context,
	id bson.ObjectID,
	worker string,
	leaseToken string,
) error {
	status, _, err := r.finishAttemptWithRetry(
		ctx,
		id,
		worker,
		leaseToken,
		"",
		"",
	)
	if err != nil {
		return err
	}

	if status != jobs.StatusSucceeded {
		return fmt.Errorf("job did not complete successfully")
	}

	return nil
}

func (r *ProcessingJobRepository) Fail(
	ctx context.Context,
	id bson.ObjectID,
	worker string,
	leaseToken string,
	errorCode string,
	message string,
) (string, *time.Time, error) {
	return r.finishAttemptWithRetry(
		ctx,
		id,
		worker,
		leaseToken,
		errorCode,
		message,
	)
}

func retryDelay(attempt int) time.Duration {
	delays := []time.Duration{
		30 * time.Second,
		2 * time.Minute,
		10 * time.Minute,
	}
	if attempt < 1 {
		attempt = 1
	}
	if attempt > len(delays) {
		attempt = len(delays)
	}
	base := delays[attempt-1]
	jitter := 0.8 + rand.Float64()*0.4
	delay := time.Duration(float64(base) * jitter)
	if delay > 15*time.Minute {
		return 15 * time.Minute
	}
	return delay
}

func (r *ProcessingJobRepository) finishAttemptWithRetry(
	ctx context.Context,
	id bson.ObjectID,
	worker string,
	leaseToken string,
	errorCode string,
	message string,
) (string, *time.Time, error) {
	if worker == "" || leaseToken == "" {
		return "", nil, fmt.Errorf("worker and lease token are required")
	}

	session, err := r.client.StartSession()
	if err != nil {
		return "", nil, err
	}
	defer session.EndSession(ctx)

	finalStatus := ""
	var nextAttempt *time.Time

	_, err = session.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		now := time.Now().UTC()
		tokenHash := hashLeaseToken(leaseToken)

		var job models.ProcessingJob

		if err := r.jobCol.FindOne(
			txCtx,
			bson.M{
				"_id":             id,
				"status":          jobs.StatusProcessing,
				"leaseOwner":      worker,
				"leaseTokenHash":  tokenHash,
				"leaseExpiresAt":  bson.M{"$gt": now},
				"cancelRequested": false,
			},
		).Decode(&job); err != nil {
			if err == mongo.ErrNoDocuments {
				return nil, fmt.Errorf(
					"job completion rejected: lease is invalid, expired, or no longer owned",
				)
			}
			return nil, err
		}
		if len(job.AttemptHistory) == 0 {
			return nil, fmt.Errorf("job has no active attempt")
		}

		last := &job.AttemptHistory[len(job.AttemptHistory)-1]
		if last.Status != jobs.AttemptProcessing {
			return nil, fmt.Errorf("active attempt is not processing")
		}
		last.FinishedAt = &now

		if errorCode == "" && message == "" {
			last.Status = jobs.AttemptSucceeded
			job.Status = jobs.StatusSucceeded
			job.FailureReason = ""
			job.CompletedAt = &now
			finalStatus = jobs.StatusSucceeded
		} else {
			last.Status = jobs.AttemptFailed
			last.ErrorCode = errorCode
			last.ErrorMessage = message
			job.FailureReason = message

			if job.Attempt < job.MaxAttempts {
				delay := retryDelay(job.Attempt)
				next := now.Add(delay)

				job.Status = jobs.StatusQueued
				job.NextAttemptAt = &next

				// Fence off previously published dispatch messages.
				job.DispatchVersion++

				nextAttempt = &next
				finalStatus = jobs.StatusQueued

			} else {
				job.Status = jobs.StatusDeadLettered
				job.CompletedAt = &now
				finalStatus = jobs.StatusDeadLettered
			}
		}

		job.UpdatedAt = now
		job.LeaseOwner = ""
		job.LeaseTokenHash = ""
		job.LeaseExpiresAt = nil
		job.LastHeartbeatAt = nil

		result, err := r.jobCol.UpdateOne(
			txCtx,
			bson.M{
				"_id":             id,
				"status":          jobs.StatusProcessing,
				"leaseOwner":      worker,
				"leaseTokenHash":  tokenHash,
				"leaseExpiresAt":  bson.M{"$gt": now},
				"cancelRequested": false,
			},
			bson.M{"$set": bson.M{
				"status":          job.Status,
				"attemptHistory":  job.AttemptHistory,
				"failureReason":   job.FailureReason,
				"completedAt":     job.CompletedAt,
				"updatedAt":       now,
				"nextAttemptAt":   job.NextAttemptAt,
				"dispatchVersion": job.DispatchVersion,
				"leaseOwner":      "",
				"leaseTokenHash":  "",
				"leaseExpiresAt":  nil,
				"lastHeartbeatAt": nil,
			}},
		)
		if err != nil {
			return nil, err
		}
		if result.MatchedCount != 1 {
			return nil, fmt.Errorf("job lease changed before completion")
		}

		documentStatus := "queued"
		documentSet := bson.M{
			"processing.status":         documentStatus,
			"processing.terminalReason": "",
			"updatedAt":                 now,
		}
		if job.Status == jobs.StatusSucceeded {
			documentSet["processing.status"] = "succeeded"
			documentSet["processing.lastProcessedAt"] = now
		}
		if job.Status == jobs.StatusDeadLettered {
			documentSet["processing.status"] = "failed"
			documentSet["processing.terminalReason"] = "retries_exhausted"
		}

		docResult, err := r.documentCol.UpdateOne(
			txCtx,
			bson.M{
				"_id":            job.DocumentID,
				"currentJobId":   id,
				"deletionStatus": "active",
			},
			bson.M{"$set": documentSet},
		)
		if err != nil {
			return nil, err
		}

		if docResult.MatchedCount != 1 {
			return nil, fmt.Errorf(
				"document is no longer active or this job is no longer current",
			)
		}

		action := "processing_job.failed"
		if job.Status == jobs.StatusSucceeded {
			action = "processing_job.succeeded"
		} else if job.Status == jobs.StatusDeadLettered {
			action = "processing_job.dead_lettered"
		} else if job.Status == jobs.StatusQueued {
			action = "processing_job.retry_scheduled"
		}

		if err := r.writeAudit(txCtx, job.DocumentID, action, id, bson.M{
			"attempt":       job.Attempt,
			"status":        job.Status,
			"errorCode":     errorCode,
			"errorMessage":  message,
			"nextAttemptAt": job.NextAttemptAt,
		}); err != nil {
			return nil, err
		}

		// Create an outbox event only when an automatic retry is scheduled.
		if job.Status == jobs.StatusQueued {
			if err := r.writeDispatchEvent(
				txCtx,
				&job,
				"processing.job_retry_requested",
				job.NextAttemptAt,
			); err != nil {
				return nil, fmt.Errorf("insert retry dispatch event: %w", err)
			}
		}

		return nil, nil
	})

	if err != nil {
		return "", nil, fmt.Errorf("finish processing attempt: %w", err)
	}
	return finalStatus, nextAttempt, nil
}

func (r *ProcessingJobRepository) Cancel(
	ctx context.Context,
	id bson.ObjectID,
) error {
	session, err := r.client.StartSession()
	if err != nil {
		return err
	}
	defer session.EndSession(ctx)

	_, err = session.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		var job models.ProcessingJob
		if err := r.jobCol.FindOne(
			txCtx,
			bson.M{"_id": id},
		).Decode(&job); err != nil {
			return nil, err
		}

		if job.Status == jobs.StatusSucceeded ||
			job.Status == jobs.StatusFailed ||
			job.Status == jobs.StatusDeadLettered ||
			job.Status == jobs.StatusCancelled {
			return nil, fmt.Errorf("terminal job cannot be cancelled")
		}

		now := time.Now().UTC()

		result, err := r.jobCol.UpdateOne(
			txCtx,
			bson.M{
				"_id":    id,
				"status": job.Status,
			},
			bson.M{
				"$set": bson.M{
					"status":          jobs.StatusCancelled,
					"cancelRequested": true,
					"updatedAt":       now,
					"completedAt":     now,
					"leaseOwner":      "",
					"leaseTokenHash":  "",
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
			return nil, err
		}

		if result.MatchedCount != 1 {
			return nil, fmt.Errorf("job changed before cancellation")
		}

		_, err = r.documentCol.UpdateOne(
			txCtx,
			bson.M{
				"_id":          job.DocumentID,
				"currentJobId": id,
			},
			bson.M{
				"$set": bson.M{
					"processing.status": "cancelled",
					"updatedAt":         now,
				},
			},
		)
		if err != nil {
			return nil, err
		}

		if err := r.writeAudit(
			txCtx,
			job.DocumentID,
			"processing_job.cancelled",
			id,
			bson.M{
				"previousStatus": job.Status,
			},
		); err != nil {
			return nil, err
		}

		return nil, nil
	})

	if err != nil {
		return fmt.Errorf("cancel job transaction: %w", err)
	}

	return nil
}

func (r *ProcessingJobRepository) ManualRetry(
	ctx context.Context,
	id bson.ObjectID,
) (*models.ProcessingJob, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return nil, err
	}
	defer session.EndSession(ctx)

	var newJob *models.ProcessingJob

	_, err = session.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		var old models.ProcessingJob
		if err := r.jobCol.FindOne(txCtx, bson.M{"_id": id}).Decode(&old); err != nil {
			return nil, err
		}

		switch old.Status {
		case jobs.StatusFailed, jobs.StatusDeadLettered, jobs.StatusCancelled:
		default:
			return nil, fmt.Errorf("manual retry requires a terminal failed, dead_lettered, or cancelled job")
		}

		now := time.Now().UTC()
		newJob = &models.ProcessingJob{
			ID:                    bson.NewObjectID(),
			DocumentID:            old.DocumentID,
			Status:                jobs.StatusQueued,
			Attempt:               0,
			MaxAttempts:           jobs.MaximumAttempts,
			RequestedDocumentType: old.RequestedDocumentType,
			AttemptHistory:        []models.JobAttempt{},
			CancelRequested:       false,
			DispatchVersion:       1,
			CreatedAt:             now,
			UpdatedAt:             now,
		}

		_, err := r.jobCol.InsertOne(txCtx, newJob)
		if err != nil {
			return nil, err
		}

		result, err := r.documentCol.UpdateOne(
			txCtx,
			bson.M{
				"_id":            old.DocumentID,
				"currentJobId":   old.ID,
				"deletionStatus": "active",
			},
			bson.M{"$set": bson.M{
				"currentJobId":              newJob.ID,
				"processing.status":         "queued",
				"processing.terminalReason": "",
				"updatedAt":                 now,
			}},
		)
		if err != nil {
			return nil, err
		}
		if result.MatchedCount != 1 {
			return nil, fmt.Errorf("document is unavailable or quarantined")
		}

		if err := r.writeAudit(
			txCtx,
			old.DocumentID,
			"processing_job.manual_retry_created",
			newJob.ID,
			bson.M{"previousJobId": old.ID.Hex()},
		); err != nil {
			return nil, err
		}

		if err := r.writeDispatchEvent(
			txCtx,
			newJob,
			"processing.job_manual_retry_requested",
			nil,
		); err != nil {
			return nil, fmt.Errorf("insert manual retry dispatch event: %w", err)
		}

		return nil, nil

	})
	if err != nil {
		return nil, fmt.Errorf("manual retry transaction: %w", err)
	}
	return newJob, nil
}

func (r *ProcessingJobRepository) writeDispatchEvent(
	ctx context.Context,
	job *models.ProcessingJob,
	eventType string,
	notBefore *time.Time,
) error {
	attempt := job.Attempt
	if attempt < 1 {
		attempt = 1
	}

	payload := bson.M{
		"jobId":                 job.ID.Hex(),
		"documentId":            job.DocumentID.Hex(),
		"dispatchVersion":       job.DispatchVersion,
		"attempt":               attempt,
		"requestedDocumentType": job.RequestedDocumentType,
	}

	event := &models.OutboxEvent{
		ID:          bson.NewObjectID(),
		EventType:   eventType,
		AggregateID: job.ID.Hex(),
		Payload:     payload,
		Status:      "pending",
		Attempts:    0,
		ScheduledAt: notBefore,
		CreatedAt:   time.Now().UTC(),
	}

	_, err := r.database.Collection("outbox_events").InsertOne(ctx, event)
	return err
}
