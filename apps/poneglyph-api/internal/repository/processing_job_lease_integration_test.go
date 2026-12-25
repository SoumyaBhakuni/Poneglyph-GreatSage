package repository

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"poneglyph-api/internal/jobs"
	"poneglyph-api/internal/models"
)

// These integration tests use a disposable database on a MongoDB replica set.
// Set TEST_MONGODB_URI (or MONGODB_URI) to the local MongoDB connection string.
// They skip automatically when no URI is configured.
type leaseTestEnvironment struct {
	client *mongo.Client
	db     *mongo.Database
	repo   *ProcessingJobRepository
}

func newLeaseTestEnvironment(t *testing.T) *leaseTestEnvironment {
	t.Helper()

	uri := os.Getenv("TEST_MONGODB_URI")
	if uri == "" {
		uri = os.Getenv("MONGODB_URI")
	}
	if uri == "" {
		t.Skip("set TEST_MONGODB_URI or MONGODB_URI to run MongoDB lease integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect to MongoDB: %v", err)
	}
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		_ = client.Disconnect(context.Background())
		t.Fatalf("ping MongoDB primary: %v (transactions require a replica set)", err)
	}

	dbName := fmt.Sprintf("poneglyph_lease_test_%d", time.Now().UnixNano())
	db := client.Database(dbName)

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		_ = db.Drop(cleanupCtx)
		_ = client.Disconnect(cleanupCtx)
	})

	return &leaseTestEnvironment{
		client: client,
		db:     db,
		repo:   NewProcessingJobRepository(db, client),
	}
}

func (e *leaseTestEnvironment) seedQueuedJob(t *testing.T) (bson.ObjectID, bson.ObjectID) {
	t.Helper()

	now := time.Now().UTC()
	documentID := bson.NewObjectID()
	jobID := bson.NewObjectID()

	document := models.Document{
		ID:             documentID,
		CurrentJobID:   &jobID,
		DeletionStatus: "active",
		Processing: models.ProcessingState{
			Status: "queued",
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	job := models.ProcessingJob{
		ID:              jobID,
		DocumentID:      documentID,
		Status:          jobs.StatusQueued,
		Attempt:         0,
		MaxAttempts:     jobs.MaximumAttempts,
		AttemptHistory:  []models.JobAttempt{},
		CancelRequested: false,
		DispatchVersion: 0,
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := e.db.Collection("documents").InsertOne(ctx, document); err != nil {
		t.Fatalf("insert test document: %v", err)
	}
	if _, err := e.db.Collection("processing_jobs").InsertOne(ctx, job); err != nil {
		t.Fatalf("insert test processing job: %v", err)
	}

	return documentID, jobID
}

func TestLeaseTokenValidWorkerCanHeartbeatAndComplete(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	_, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started, err := env.repo.Start(ctx, jobID, "worker-a", 0)
	if err != nil {
		t.Fatalf("start job: %v", err)
	}
	if started.LeaseToken == "" {
		t.Fatal("Start returned an empty lease token")
	}
	if started.LeaseTokenHash == "" {
		t.Fatal("Start did not persist a lease-token hash in the returned model")
	}

	if err := env.repo.Heartbeat(ctx, jobID, "worker-a", started.LeaseToken); err != nil {
		t.Fatalf("heartbeat with valid token: %v", err)
	}
	if err := env.repo.Complete(ctx, jobID, "worker-a", started.LeaseToken); err != nil {
		t.Fatalf("complete with valid token: %v", err)
	}

	job, err := env.repo.FindByID(ctx, jobID)
	if err != nil {
		t.Fatalf("read completed job: %v", err)
	}
	if job == nil || job.Status != jobs.StatusSucceeded {
		t.Fatalf("expected job status %q, got %#v", jobs.StatusSucceeded, job)
	}
	if job.LeaseTokenHash != "" {
		t.Fatal("completion did not clear the persisted lease-token hash")
	}
}

func TestLeaseTokenRejectsWrongToken(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	_, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started, err := env.repo.Start(ctx, jobID, "worker-a", 0)
	if err != nil {
		t.Fatalf("start job: %v", err)
	}

	if err := env.repo.Heartbeat(ctx, jobID, "worker-a", "not-the-issued-token"); err == nil {
		t.Fatal("heartbeat unexpectedly accepted an invalid token")
	}
	if err := env.repo.Complete(ctx, jobID, "worker-a", "not-the-issued-token"); err == nil {
		t.Fatal("completion unexpectedly accepted an invalid token")
	}

	// The valid token must remain usable after rejected requests.
	if err := env.repo.Complete(ctx, jobID, "worker-a", started.LeaseToken); err != nil {
		t.Fatalf("complete with original valid token: %v", err)
	}
}

func TestLeaseTokenRejectsExpiredLease(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	_, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started, err := env.repo.Start(ctx, jobID, "worker-a", 0)
	if err != nil {
		t.Fatalf("start job: %v", err)
	}

	expiredAt := time.Now().UTC().Add(-time.Minute)
	if _, err := env.db.Collection("processing_jobs").UpdateOne(
		ctx,
		bson.M{"_id": jobID},
		bson.M{"$set": bson.M{"leaseExpiresAt": expiredAt}},
	); err != nil {
		t.Fatalf("expire test lease: %v", err)
	}

	if err := env.repo.Heartbeat(ctx, jobID, "worker-a", started.LeaseToken); err == nil {
		t.Fatal("heartbeat unexpectedly accepted an expired lease")
	}
	if err := env.repo.Complete(ctx, jobID, "worker-a", started.LeaseToken); err == nil {
		t.Fatal("completion unexpectedly accepted an expired lease")
	}
}

func TestOldLeaseTokenRejectedAfterLeaseReplacement(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	_, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	first, err := env.repo.Start(ctx, jobID, "worker-old", 0)
	if err != nil {
		t.Fatalf("start first lease: %v", err)
	}

	// Simulate recovery returning the job to the queue before another worker
	// claims it. The replacement Start call issues a fresh, independent token.
	if _, err := env.db.Collection("processing_jobs").UpdateOne(
		ctx,
		bson.M{"_id": jobID, "status": jobs.StatusProcessing},
		bson.M{"$set": bson.M{
			"status":          jobs.StatusQueued,
			"leaseOwner":      "",
			"leaseTokenHash":  "",
			"leaseExpiresAt":  nil,
			"lastHeartbeatAt": nil,
		}},
	); err != nil {
		t.Fatalf("simulate lease recovery: %v", err)
	}

	second, err := env.repo.Start(ctx, jobID, "worker-new", 0)
	if err != nil {
		t.Fatalf("start replacement lease: %v", err)
	}
	if first.LeaseToken == second.LeaseToken {
		t.Fatal("replacement lease reused the previous token")
	}

	if err := env.repo.Complete(ctx, jobID, "worker-old", first.LeaseToken); err == nil {
		t.Fatal("old worker unexpectedly completed a job after lease replacement")
	}
	if err := env.repo.Complete(ctx, jobID, "worker-new", second.LeaseToken); err != nil {
		t.Fatalf("replacement worker could not complete job: %v", err)
	}
}

func TestRecoverExpiredLeaseSchedulesRetry(t *testing.T) {
    env := newLeaseTestEnvironment(t)
    documentID, jobID := env.seedQueuedJob(t)

    ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
    defer cancel()

    started, err := env.repo.Start(ctx, jobID, "worker-a", 0)
    if err != nil {
        t.Fatalf("start job: %v", err)
    }

    expiredAt := time.Now().UTC().Add(-time.Minute)
    _, err = env.db.Collection("processing_jobs").UpdateOne(
        ctx,
        bson.M{"_id": jobID},
        bson.M{"$set": bson.M{"leaseExpiresAt": expiredAt}},
    )
    if err != nil {
        t.Fatalf("expire lease: %v", err)
    }

    recovered, err := env.repo.RecoverExpiredLeases(ctx, 50)
    if err != nil {
        t.Fatalf("recover expired leases: %v", err)
    }
    if recovered != 1 {
        t.Fatalf("expected 1 recovered job, got %d", recovered)
    }

    job, err := env.repo.FindByID(ctx, jobID)
    if err != nil {
        t.Fatalf("read recovered job: %v", err)
    }

    if job.Status != jobs.StatusQueued {
        t.Fatalf("expected queued status, got %q", job.Status)
    }
    if job.Attempt != 1 {
        t.Fatalf("expected attempt to remain 1 until next worker claim, got %d", job.Attempt)
    }
    if job.DispatchVersion != 1 {
        t.Fatalf("expected dispatch version 1, got %d", job.DispatchVersion)
    }
    if job.NextAttemptAt == nil || !job.NextAttemptAt.After(time.Now().UTC()) {
        t.Fatal("expected a future retry time")
    }
    if job.LeaseOwner != "" || job.LeaseTokenHash != "" || job.LeaseExpiresAt != nil {
        t.Fatal("recovery did not clear lease fields")
    }

    if len(job.AttemptHistory) != 1 {
        t.Fatalf("expected 1 attempt history entry, got %d", len(job.AttemptHistory))
    }

    attempt := job.AttemptHistory[0]
    if attempt.Status != jobs.AttemptFailed {
        t.Fatalf("expected failed attempt, got %q", attempt.Status)
    }
    if attempt.ErrorCode != "worker_lease_expired" {
        t.Fatalf("unexpected error code: %q", attempt.ErrorCode)
    }
    if attempt.FinishedAt == nil {
        t.Fatal("expected attempt finish time")
    }

    var document models.Document
    err = env.db.Collection("documents").FindOne(
        ctx,
        bson.M{"_id": documentID},
    ).Decode(&document)
    if err != nil {
        t.Fatalf("read document: %v", err)
    }
    if document.Processing.Status != "queued" {
        t.Fatalf("expected document queued, got %q", document.Processing.Status)
    }

    var auditCount int64
    auditCount, err = env.db.Collection("audit_logs").CountDocuments(
        ctx,
        bson.M{
            "targetId": jobID.Hex(),
            "action":   "processing_job.retry_scheduled",
        },
    )
    if err != nil {
        t.Fatalf("count audit records: %v", err)
    }
    if auditCount != 1 {
        t.Fatalf("expected 1 recovery audit record, got %d", auditCount)
    }

    var event models.OutboxEvent
    err = env.db.Collection("outbox_events").FindOne(
        ctx,
        bson.M{
            "eventType": "processing.job_retry_requested",
            "payload.jobId": jobID.Hex(),
        },
    ).Decode(&event)
    if err != nil {
        t.Fatalf("find retry dispatch event: %v", err)
    }

    if event.Status != "pending" {
        t.Fatalf("expected pending outbox event, got %q", event.Status)
    }
    if event.NextAttemptAt == nil || !event.NextAttemptAt.Equal(*job.NextAttemptAt) {
        t.Fatal("outbox event retry time does not match processing job")
    }

    dispatchVersion, ok := event.Payload["dispatchVersion"].(int64)
    if !ok {
        t.Fatalf("unexpected dispatchVersion type: %T", event.Payload["dispatchVersion"])
    }
    if dispatchVersion != job.DispatchVersion {
        t.Fatalf("event dispatch version %d does not match job version %d",
            dispatchVersion, job.DispatchVersion)
    }

    if err := env.repo.Heartbeat(ctx, jobID, "worker-a", started.LeaseToken); err == nil {
        t.Fatal("old worker lease unexpectedly remained valid after recovery")
    }

    recoveredAgain, err := env.repo.RecoverExpiredLeases(ctx, 50)
    if err != nil {
        t.Fatalf("second recovery pass: %v", err)
    }
    if recoveredAgain != 0 {
        t.Fatalf("expected second recovery pass to recover 0 jobs, got %d", recoveredAgain)
    }
}

func TestRecoverExpiredLeaseDeadLettersAfterMaxAttempts(t *testing.T) {
    env := newLeaseTestEnvironment(t)
    documentID, jobID := env.seedQueuedJob(t)

    ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
    defer cancel()

    started, err := env.repo.Start(ctx, jobID, "worker-a", 0)
    if err != nil {
        t.Fatalf("start job: %v", err)
    }

    _, err = env.db.Collection("processing_jobs").UpdateOne(
        ctx,
        bson.M{"_id": jobID},
        bson.M{"$set": bson.M{
            "attempt":        jobs.MaximumAttempts,
            "leaseExpiresAt": time.Now().UTC().Add(-time.Minute),
        }},
    )
    if err != nil {
        t.Fatalf("prepare exhausted job: %v", err)
    }

    recovered, err := env.repo.RecoverExpiredLeases(ctx, 50)
    if err != nil {
        t.Fatalf("recover expired lease: %v", err)
    }
    if recovered != 1 {
        t.Fatalf("expected 1 recovered job, got %d", recovered)
    }

    job, err := env.repo.FindByID(ctx, jobID)
    if err != nil {
        t.Fatalf("read recovered job: %v", err)
    }

    if job.Status != jobs.StatusDeadLettered {
        t.Fatalf("expected dead_lettered status, got %q", job.Status)
    }
    if job.Attempt != jobs.MaximumAttempts {
        t.Fatalf("expected attempt %d, got %d", jobs.MaximumAttempts, job.Attempt)
    }
    if job.NextAttemptAt != nil {
        t.Fatal("dead-lettered job unexpectedly has a next attempt time")
    }
    if job.CompletedAt == nil {
        t.Fatal("expected completedAt for dead-lettered job")
    }
    if job.LeaseOwner != "" || job.LeaseTokenHash != "" ||
        job.LeaseExpiresAt != nil || job.LastHeartbeatAt != nil {
        t.Fatal("dead-lettered job still has lease fields")
    }

    if len(job.AttemptHistory) != 1 {
        t.Fatalf("expected 1 attempt history entry, got %d", len(job.AttemptHistory))
    }

    attempt := job.AttemptHistory[0]
    if attempt.Status != jobs.AttemptFailed {
        t.Fatalf("expected failed attempt, got %q", attempt.Status)
    }
    if attempt.ErrorCode != "worker_lease_expired" {
        t.Fatalf("unexpected error code: %q", attempt.ErrorCode)
    }

    var document models.Document
    err = env.db.Collection("documents").FindOne(
        ctx,
        bson.M{"_id": documentID},
    ).Decode(&document)
    if err != nil {
        t.Fatalf("read document: %v", err)
    }

    if document.Processing.Status != "failed" {
        t.Fatalf("expected document status failed, got %q", document.Processing.Status)
    }
    if document.Processing.TerminalReason != "retries_exhausted" {
        t.Fatalf("expected terminal reason retries_exhausted, got %q",
            document.Processing.TerminalReason)
    }

    eventCount, err := env.db.Collection("outbox_events").CountDocuments(
        ctx,
        bson.M{
            "eventType":     "processing.job_retry_requested",
            "payload.jobId": jobID.Hex(),
        },
    )
    if err != nil {
        t.Fatalf("count retry events: %v", err)
    }
    if eventCount != 0 {
        t.Fatalf("expected no retry event after exhaustion, got %d", eventCount)
    }

    auditCount, err := env.db.Collection("audit_logs").CountDocuments(
        ctx,
        bson.M{
            "targetId": jobID.Hex(),
            "action":   "processing_job.dead_lettered",
        },
    )
    if err != nil {
        t.Fatalf("count audit records: %v", err)
    }
    if auditCount != 1 {
        t.Fatalf("expected 1 dead-letter audit record, got %d", auditCount)
    }

    if err := env.repo.Heartbeat(ctx, jobID, "worker-a", started.LeaseToken); err == nil {
        t.Fatal("old worker token unexpectedly remained valid after dead-lettering")
    }
}
