package repository

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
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
			"eventType":     "processing.job_retry_requested",
			"payload.jobId": jobID.Hex(),
		},
	).Decode(&event)
	if err != nil {
		t.Fatalf("find retry dispatch event: %v", err)
	}

	if event.Status != "pending" {
		t.Fatalf("expected pending outbox event, got %q", event.Status)
	}
	if event.ScheduledAt == nil || !event.ScheduledAt.Equal(*job.NextAttemptAt) {
		t.Fatal("outbox event scheduled time does not match processing job")
	}

	if event.NextAttemptAt != nil {
		t.Fatal("new outbox event unexpectedly has publisher retry backoff")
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

func prepareExpiredLease(
	t *testing.T,
	env *leaseTestEnvironment,
) (bson.ObjectID, bson.ObjectID, string) {
	t.Helper()

	documentID, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	started, err := env.repo.Start(ctx, jobID, "worker-stale", 0)
	if err != nil {
		t.Fatalf("start job: %v", err)
	}

	_, err = env.db.Collection("processing_jobs").UpdateOne(
		ctx,
		bson.M{"_id": jobID},
		bson.M{
			"$set": bson.M{
				"leaseExpiresAt": time.Now().UTC().Add(-time.Minute),
			},
		},
	)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	return documentID, jobID, started.LeaseToken
}

func assertStaleJobCancelled(
	t *testing.T,
	env *leaseTestEnvironment,
	jobID bson.ObjectID,
	reason string,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	job, err := env.repo.FindByID(ctx, jobID)
	if err != nil {
		t.Fatalf("read stale job: %v", err)
	}

	if job.Status != jobs.StatusCancelled {
		t.Fatalf("expected cancelled status, got %q", job.Status)
	}

	if !job.CancelRequested {
		t.Fatal("expected cancelRequested to be true")
	}

	if job.DispatchVersion != 1 {
		t.Fatalf("expected dispatch version 1, got %d", job.DispatchVersion)
	}

	if job.CompletedAt == nil {
		t.Fatal("expected completedAt")
	}

	if job.NextAttemptAt != nil {
		t.Fatal("cancelled job unexpectedly has nextAttemptAt")
	}

	if job.LeaseOwner != "" ||
		job.LeaseTokenHash != "" ||
		job.LeaseExpiresAt != nil ||
		job.LastHeartbeatAt != nil {
		t.Fatal("cancelled job still has lease fields")
	}

	if len(job.AttemptHistory) != 1 {
		t.Fatalf("expected one attempt history entry, got %d",
			len(job.AttemptHistory))
	}

	attempt := job.AttemptHistory[0]

	if attempt.Status != jobs.AttemptFailed {
		t.Fatalf("expected failed attempt, got %q", attempt.Status)
	}

	if attempt.ErrorCode != "worker_lease_expired" {
		t.Fatalf("unexpected attempt error code: %q", attempt.ErrorCode)
	}

	auditCount, err := env.db.Collection("audit_logs").CountDocuments(
		ctx,
		bson.M{
			"targetId":       jobID.Hex(),
			"action":         "processing_job.cancelled",
			"details.reason": reason,
		},
	)
	if err != nil {
		t.Fatalf("count cancellation audits: %v", err)
	}

	if auditCount != 1 {
		t.Fatalf("expected one cancellation audit, got %d", auditCount)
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
		t.Fatalf("expected no retry event, got %d", eventCount)
	}
}

func TestRecoverExpiredLeaseCancelsSupersededJob(t *testing.T) {
	env := newLeaseTestEnvironment(t)

	documentID, oldJobID, oldToken := prepareExpiredLease(t, env)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	newJobID := bson.NewObjectID()

	now := time.Now().UTC()

	newJob := models.ProcessingJob{
		ID:             newJobID,
		DocumentID:     documentID,
		Status:         jobs.StatusQueued,
		Attempt:        0,
		MaxAttempts:    jobs.MaximumAttempts,
		AttemptHistory: []models.JobAttempt{},
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	if _, err := env.db.Collection("processing_jobs").InsertOne(
		ctx,
		newJob,
	); err != nil {
		t.Fatalf("insert newer job: %v", err)
	}

	_, err := env.db.Collection("documents").UpdateOne(
		ctx,
		bson.M{"_id": documentID},
		bson.M{
			"$set": bson.M{
				"currentJobId":      newJobID,
				"processing.status": "queued",
			},
		},
	)
	if err != nil {
		t.Fatalf("assign newer job to document: %v", err)
	}

	recovered, err := env.repo.RecoverExpiredLeases(ctx, 50)
	if err != nil {
		t.Fatalf("recover expired lease: %v", err)
	}

	if recovered != 1 {
		t.Fatalf("expected one recovered stale job, got %d", recovered)
	}

	assertStaleJobCancelled(t, env, oldJobID, "job_superseded")

	var document models.Document
	if err := env.db.Collection("documents").FindOne(
		ctx,
		bson.M{"_id": documentID},
	).Decode(&document); err != nil {
		t.Fatalf("read document: %v", err)
	}

	if document.CurrentJobID == nil || *document.CurrentJobID != newJobID {
		t.Fatal("newer currentJobId was changed")
	}

	if document.Processing.Status != "queued" {
		t.Fatalf("newer document state was changed: %q",
			document.Processing.Status)
	}

	if err := env.repo.Heartbeat(
		ctx,
		oldJobID,
		"worker-stale",
		oldToken,
	); err == nil {
		t.Fatal("old lease token unexpectedly remained valid")
	}

	recoveredAgain, err := env.repo.RecoverExpiredLeases(ctx, 50)
	if err != nil {
		t.Fatalf("second recovery pass: %v", err)
	}

	if recoveredAgain != 0 {
		t.Fatalf("expected no second recovery, got %d", recoveredAgain)
	}
}

func TestRecoverExpiredLeaseCancelsQuarantinedDocumentJob(t *testing.T) {
	env := newLeaseTestEnvironment(t)

	documentID, jobID, _ := prepareExpiredLease(t, env)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, err := env.db.Collection("documents").UpdateOne(
		ctx,
		bson.M{"_id": documentID},
		bson.M{
			"$set": bson.M{
				"deletionStatus": "quarantined",
			},
		},
	)
	if err != nil {
		t.Fatalf("quarantine test document: %v", err)
	}

	recovered, err := env.repo.RecoverExpiredLeases(ctx, 50)
	if err != nil {
		t.Fatalf("recover quarantined document job: %v", err)
	}

	if recovered != 1 {
		t.Fatalf("expected one recovered job, got %d", recovered)
	}

	assertStaleJobCancelled(t, env, jobID, "document_not_active")

	var document models.Document
	if err := env.db.Collection("documents").FindOne(
		ctx,
		bson.M{"_id": documentID},
	).Decode(&document); err != nil {
		t.Fatalf("read quarantined document: %v", err)
	}

	if document.DeletionStatus != "quarantined" {
		t.Fatal("recovery unexpectedly changed deletion status")
	}

	if document.Processing.Status != "processing" {
		t.Fatalf("recovery unexpectedly changed processing status: %q",
			document.Processing.Status)
	}
}

func TestRecoverExpiredLeaseCancelsJobWhenDocumentMissing(t *testing.T) {
	env := newLeaseTestEnvironment(t)

	documentID, jobID, _ := prepareExpiredLease(t, env)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if _, err := env.db.Collection("documents").DeleteOne(
		ctx,
		bson.M{"_id": documentID},
	); err != nil {
		t.Fatalf("delete test document: %v", err)
	}

	recovered, err := env.repo.RecoverExpiredLeases(ctx, 50)
	if err != nil {
		t.Fatalf("recover job with missing document: %v", err)
	}

	if recovered != 1 {
		t.Fatalf("expected one recovered job, got %d", recovered)
	}

	assertStaleJobCancelled(t, env, jobID, "document_missing")
}

func TestConcurrentExpiredLeaseRecoveryProcessesJobOnce(t *testing.T) {
	env := newLeaseTestEnvironment(t)

	_, jobID, _ := prepareExpiredLease(t, env)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const workers = 2

	var wg sync.WaitGroup
	results := make(chan int64, workers)
	errors := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			recovered, err := env.repo.RecoverExpiredLeases(ctx, 50)
			if err != nil {
				errors <- err
				return
			}

			results <- recovered
		}()
	}

	wg.Wait()
	close(results)
	close(errors)

	for err := range errors {
		t.Errorf("concurrent recovery failed: %v", err)
	}

	var totalRecovered int64

	for count := range results {
		totalRecovered += count
	}

	if totalRecovered != 1 {
		t.Fatalf("expected exactly one recovery, got %d", totalRecovered)
	}

	job, err := env.repo.FindByID(ctx, jobID)
	if err != nil {
		t.Fatalf("read recovered job: %v", err)
	}

	if job.Status != jobs.StatusQueued {
		t.Fatalf("expected queued job after normal recovery, got %q", job.Status)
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

	if eventCount != 1 {
		t.Fatalf("expected exactly one retry event, got %d", eventCount)
	}
}

func TestStartRejectsStaleDispatchVersion(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	_, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, err := env.db.Collection("processing_jobs").UpdateOne(
		ctx,
		bson.M{"_id": jobID},
		bson.M{"$set": bson.M{"dispatchVersion": int64(1)}},
	)
	if err != nil {
		t.Fatalf("update dispatch version: %v", err)
	}

	_, err = env.repo.Start(ctx, jobID, "worker-a", 0)
	if err == nil || !strings.Contains(err.Error(), "stale dispatch version") {
		t.Fatalf("expected stale dispatch version error, got %v", err)
	}

	job, err := env.repo.FindByID(ctx, jobID)
	if err != nil {
		t.Fatalf("read job: %v", err)
	}

	if job.Status != jobs.StatusQueued || job.Attempt != 0 {
		t.Fatalf(
			"stale dispatch changed job state: status=%q attempt=%d",
			job.Status,
			job.Attempt,
		)
	}
}

func TestStartRejectsRetryBeforeDueTime(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	_, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	future := time.Now().UTC().Add(time.Hour)

	_, err := env.db.Collection("processing_jobs").UpdateOne(
		ctx,
		bson.M{"_id": jobID},
		bson.M{
			"$set": bson.M{
				"dispatchVersion": int64(1),
				"nextAttemptAt":   future,
			},
		},
	)
	if err != nil {
		t.Fatalf("schedule future retry: %v", err)
	}

	_, err = env.repo.Start(ctx, jobID, "worker-a", 1)
	if err == nil || !strings.Contains(err.Error(), "retry is not due yet") {
		t.Fatalf("expected retry-not-due error, got %v", err)
	}

	job, err := env.repo.FindByID(ctx, jobID)
	if err != nil {
		t.Fatalf("read job: %v", err)
	}

	if job.Status != jobs.StatusQueued || job.Attempt != 0 {
		t.Fatalf(
			"early retry changed job state: status=%q attempt=%d",
			job.Status,
			job.Attempt,
		)
	}
}

func TestCancelClearsAllLeaseFieldsAndFencesDispatch(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	_, jobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	started, err := env.repo.Start(ctx, jobID, "worker-a", 0)
	if err != nil {
		t.Fatalf("start job: %v", err)
	}

	if started.LeaseToken == "" {
		t.Fatal("expected a lease token")
	}

	if err := env.repo.Cancel(ctx, jobID); err != nil {
		t.Fatalf("cancel job: %v", err)
	}

	job, err := env.repo.FindByID(ctx, jobID)
	if err != nil {
		t.Fatalf("read cancelled job: %v", err)
	}

	if job.Status != jobs.StatusCancelled {
		t.Fatalf("expected cancelled status, got %q", job.Status)
	}

	if !job.CancelRequested {
		t.Fatal("expected cancelRequested to be true")
	}

	if job.DispatchVersion != 1 {
		t.Fatalf("expected dispatch version 1, got %d", job.DispatchVersion)
	}

	if job.CompletedAt == nil {
		t.Fatal("expected completedAt to be set")
	}

	if job.LeaseOwner != "" ||
		job.LeaseTokenHash != "" ||
		job.LeaseExpiresAt != nil ||
		job.LastHeartbeatAt != nil ||
		job.NextAttemptAt != nil {
		t.Fatal("cancelled job still contains active lease or retry fields")
	}

	_, err = env.repo.Start(ctx, jobID, "worker-b", 1)
	if err == nil {
		t.Fatal("cancelled job was unexpectedly claimable")
	}

	if err := env.repo.Heartbeat(
		ctx,
		jobID,
		"worker-a",
		started.LeaseToken,
	); err == nil {
		t.Fatal("cancelled job accepted the old lease token")
	}

	var document models.Document
	if err := env.db.Collection("documents").FindOne(
		ctx,
		bson.M{"_id": job.DocumentID},
	).Decode(&document); err != nil {
		t.Fatalf("read document: %v", err)
	}

	if document.Processing.Status != "cancelled" {
		t.Fatalf(
			"expected document status cancelled, got %q",
			document.Processing.Status,
		)
	}
}

func TestManualRetryCreatesNewJob(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	documentID, oldJobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, err := env.db.Collection("processing_jobs").UpdateOne(
		ctx,
		bson.M{"_id": oldJobID},
		bson.M{
			"$set": bson.M{
				"status": jobs.StatusFailed,
			},
		},
	)
	if err != nil {
		t.Fatalf("mark old job failed: %v", err)
	}

	_, err = env.db.Collection("documents").UpdateOne(
		ctx,
		bson.M{"_id": documentID},
		bson.M{
			"$set": bson.M{
				"processing.status": "failed",
			},
		},
	)
	if err != nil {
		t.Fatalf("mark document failed: %v", err)
	}

	newJob, err := env.repo.ManualRetry(ctx, oldJobID)
	if err != nil {
		t.Fatalf("manual retry: %v", err)
	}

	if newJob.ID == oldJobID {
		t.Fatal("manual retry reused the old job ID")
	}

	if newJob.DocumentID != documentID {
		t.Fatal("manual retry created a job for the wrong document")
	}

	if newJob.Status != jobs.StatusQueued {
		t.Fatalf("expected queued status, got %q", newJob.Status)
	}

	if newJob.Attempt != 0 {
		t.Fatalf("expected attempt 0 before first claim, got %d", newJob.Attempt)
	}

	if newJob.DispatchVersion != 1 {
		t.Fatalf(
			"expected new job dispatch version 1, got %d",
			newJob.DispatchVersion,
		)
	}

	if newJob.CancelRequested {
		t.Fatal("new job unexpectedly has cancelRequested set")
	}

	if len(newJob.AttemptHistory) != 0 {
		t.Fatalf(
			"expected empty attempt history, got %d entries",
			len(newJob.AttemptHistory),
		)
	}

	var document models.Document
	if err := env.db.Collection("documents").FindOne(
		ctx,
		bson.M{"_id": documentID},
	).Decode(&document); err != nil {
		t.Fatalf("read document: %v", err)
	}

	if document.CurrentJobID == nil || *document.CurrentJobID != newJob.ID {
		t.Fatal("document does not reference the new job")
	}

	if document.Processing.Status != "queued" {
		t.Fatalf(
			"expected document queued status, got %q",
			document.Processing.Status,
		)
	}

	eventCount, err := env.db.Collection("outbox_events").CountDocuments(
		ctx,
		bson.M{
			"eventType":     "processing.job_manual_retry_requested",
			"payload.jobId": newJob.ID.Hex(),
		},
	)
	if err != nil {
		t.Fatalf("count manual retry events: %v", err)
	}

	if eventCount != 1 {
		t.Fatalf("expected one manual retry event, got %d", eventCount)
	}
}

func TestManualRetryRollsBackWhenDocumentQuarantined(t *testing.T) {
	env := newLeaseTestEnvironment(t)
	documentID, oldJobID := env.seedQueuedJob(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, err := env.db.Collection("processing_jobs").UpdateOne(
		ctx,
		bson.M{"_id": oldJobID},
		bson.M{
			"$set": bson.M{
				"status": jobs.StatusFailed,
			},
		},
	)
	if err != nil {
		t.Fatalf("mark old job failed: %v", err)
	}

	_, err = env.db.Collection("documents").UpdateOne(
		ctx,
		bson.M{"_id": documentID},
		bson.M{
			"$set": bson.M{
				"deletionStatus": "quarantined",
			},
		},
	)
	if err != nil {
		t.Fatalf("quarantine document: %v", err)
	}

	_, err = env.repo.ManualRetry(ctx, oldJobID)
	if err == nil {
		t.Fatal("manual retry unexpectedly succeeded for quarantined document")
	}

	jobCount, err := env.db.Collection("processing_jobs").CountDocuments(
		ctx,
		bson.M{"documentId": documentID},
	)
	if err != nil {
		t.Fatalf("count processing jobs: %v", err)
	}

	if jobCount != 1 {
		t.Fatalf(
			"expected transaction rollback to preserve one job, got %d",
			jobCount,
		)
	}

	eventCount, err := env.db.Collection("outbox_events").CountDocuments(
		ctx,
		bson.M{
			"eventType": "processing.job_manual_retry_requested",
		},
	)
	if err != nil {
		t.Fatalf("count outbox events: %v", err)
	}

	if eventCount != 0 {
		t.Fatalf(
			"expected no manual retry event after rollback, got %d",
			eventCount,
		)
	}
}
