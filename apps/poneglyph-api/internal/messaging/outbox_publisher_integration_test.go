package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"poneglyph-api/internal/models"
)

type outboxTestEnvironment struct {
	client *mongo.Client
	db     *mongo.Database
}

func newOutboxTestEnvironment(t *testing.T) *outboxTestEnvironment {
	t.Helper()

	uri := os.Getenv("TEST_MONGODB_URI")
	if uri == "" {
		uri = os.Getenv("MONGODB_URI")
	}
	if uri == "" {
		t.Skip("set TEST_MONGODB_URI or MONGODB_URI to run MongoDB outbox integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect to MongoDB: %v", err)
	}

	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		_ = client.Disconnect(context.Background())
		t.Fatalf("ping MongoDB primary: %v (replica set required)", err)
	}

	dbName := fmt.Sprintf("poneglyph_outbox_test_%d", time.Now().UnixNano())
	db := client.Database(dbName)

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		_ = db.Drop(cleanupCtx)
		_ = client.Disconnect(cleanupCtx)
	})

	return &outboxTestEnvironment{
		client: client,
		db:     db,
	}
}

func (e *outboxTestEnvironment) seedOutboxEvent(
	t *testing.T,
	fields bson.M,
) bson.ObjectID {
	t.Helper()

	id := bson.NewObjectID()
	now := time.Now().UTC()

	doc := bson.M{
		"_id":         id,
		"eventType":   "processing.job_requested",
		"aggregateId": bson.NewObjectID().Hex(),
		"payload":     bson.M{"jobId": bson.NewObjectID().Hex()},
		"status":      "pending",
		"attempts":    0,
		"createdAt":   now,
	}

	for key, value := range fields {
		doc[key] = value
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := e.db.Collection("outbox_events").InsertOne(ctx, doc); err != nil {
		t.Fatalf("insert test outbox event: %v", err)
	}

	return id
}

func (e *outboxTestEnvironment) readEvent(
	t *testing.T,
	id bson.ObjectID,
) models.OutboxEvent {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var event models.OutboxEvent
	err := e.db.Collection("outbox_events").
		FindOne(ctx, bson.M{"_id": id}).
		Decode(&event)
	if err != nil {
		t.Fatalf("read outbox event: %v", err)
	}

	return event
}

func (e *outboxTestEnvironment) publisher(
	publish func(context.Context, string, string, string, string, []byte) error,
) *OutboxPublisher {
	return &OutboxPublisher{
		db:  e.db,
		log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		rabbit: &RabbitMQ{
			RoutingKey: "processing.job_requested",
		},
		publishConfirmed: publish,
	}
}

func TestOutboxPublishOneMarksEventPublished(t *testing.T) {
	env := newOutboxTestEnvironment(t)
	id := env.seedOutboxEvent(t, nil)

	var publishCalls int

	publisher := env.publisher(func(
		ctx context.Context,
		eventType string,
		routingKey string,
		messageID string,
		expiration string,
		body []byte,
	) error {
		publishCalls++

		if eventType != "processing.job_requested" {
			t.Errorf("event type = %q", eventType)
		}
		if routingKey != "processing.job_requested" {
			t.Errorf("routing key = %q", routingKey)
		}
		if messageID != id.Hex() {
			t.Errorf("message ID = %q, want %q", messageID, id.Hex())
		}
		if expiration != "" {
			t.Errorf("unexpected expiration: %q", expiration)
		}

		var envelope map[string]any
		if err := json.Unmarshal(body, &envelope); err != nil {
			t.Errorf("decode published envelope: %v", err)
		} else {
			if envelope["eventId"] != id.Hex() {
				t.Errorf("envelope eventId = %v, want %s", envelope["eventId"], id.Hex())
			}
			if envelope["schemaVersion"] != "1.0" || envelope["source"] != "poneglyph-api" {
				t.Errorf("missing shared envelope metadata: %#v", envelope)
			}
			payload, ok := envelope["payload"].(map[string]any)
			if !ok || payload["jobId"] == nil {
				t.Errorf("expected nested payload.jobId, got %#v", envelope["payload"])
			}
		}

		return nil
	})

	ctx := context.Background()
	if err := publisher.PublishOne(ctx); err != nil {
		t.Fatalf("PublishOne: %v", err)
	}

	if publishCalls != 1 {
		t.Fatalf("publish calls = %d, want 1", publishCalls)
	}

	event := env.readEvent(t, id)

	if event.Status != "published" {
		t.Fatalf("status = %q, want published", event.Status)
	}
	if event.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", event.Attempts)
	}
	if event.PublishedAt == nil {
		t.Fatal("publishedAt was not set")
	}
	if event.LeaseToken != "" || event.LockedAt != nil || event.LeaseExpiresAt != nil {
		t.Fatal("published event retained lease fields")
	}
	if event.NextAttemptAt != nil {
		t.Fatal("published event retained nextAttemptAt")
	}
}

func TestOutboxPublishOneReleasesEventAfterPublishFailure(t *testing.T) {
	env := newOutboxTestEnvironment(t)
	id := env.seedOutboxEvent(t, nil)

	publishErr := errors.New("simulated broker failure")

	publisher := env.publisher(func(
		context.Context,
		string,
		string,
		string,
		string,
		[]byte,
	) error {
		return publishErr
	})

	err := publisher.PublishOne(context.Background())
	if err == nil {
		t.Fatal("expected PublishOne to return an error")
	}
	if !errors.Is(err, publishErr) {
		t.Fatalf("error = %v, want wrapped publish error %v", err, publishErr)
	}

	event := env.readEvent(t, id)

	if event.Status != "pending" {
		t.Fatalf("status = %q, want pending", event.Status)
	}
	if event.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", event.Attempts)
	}
	if event.NextAttemptAt == nil {
		t.Fatal("nextAttemptAt was not set")
	}

	remaining := time.Until(*event.NextAttemptAt)
	if remaining < time.Second || remaining > 3*time.Second {
		t.Fatalf("first retry delay = %v, want approximately 2 seconds", remaining)
	}

	if event.LeaseToken != "" || event.LockedAt != nil || event.LeaseExpiresAt != nil {
		t.Fatal("failed publish retained lease fields")
	}
}

func TestOutboxPublishOneReclaimsExpiredLease(t *testing.T) {
	env := newOutboxTestEnvironment(t)

	expired := time.Now().UTC().Add(-time.Minute)
	id := env.seedOutboxEvent(t, bson.M{
		"status":         "publishing",
		"attempts":       1,
		"lockedAt":       expired,
		"leaseExpiresAt": expired,
		"leaseToken":     "old-expired-token",
	})

	publisher := env.publisher(func(
		context.Context,
		string,
		string,
		string,
		string,
		[]byte,
	) error {
		return nil
	})

	if err := publisher.PublishOne(context.Background()); err != nil {
		t.Fatalf("PublishOne should reclaim expired lease: %v", err)
	}

	event := env.readEvent(t, id)

	if event.Status != "published" {
		t.Fatalf("status = %q, want published", event.Status)
	}
	if event.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", event.Attempts)
	}
	if event.PublishedAt == nil {
		t.Fatal("publishedAt was not set after reclaim")
	}
	if event.LeaseToken != "" {
		t.Fatal("lease token was not cleared after publishing")
	}
}

func TestOutboxPublishOneCannotFinalizeWithStaleLeaseToken(t *testing.T) {
	env := newOutboxTestEnvironment(t)
	id := env.seedOutboxEvent(t, nil)

	publisher := env.publisher(func(
		ctx context.Context,
		eventType string,
		routingKey string,
		messageID string,
		expiration string,
		body []byte,
	) error {
		// Simulate another publisher taking ownership before this
		// publisher attempts to mark the event as published.
		_, err := env.db.Collection("outbox_events").UpdateOne(
			ctx,
			bson.M{
				"_id":    id,
				"status": "publishing",
			},
			bson.M{
				"$set": bson.M{
					"leaseToken":     "newer-publisher-token",
					"leaseExpiresAt": time.Now().UTC().Add(time.Minute),
				},
			},
		)
		return err
	})

	err := publisher.PublishOne(context.Background())
	if err == nil {
		t.Fatal("expected stale publisher to lose its lease")
	}

	event := env.readEvent(t, id)

	if event.Status != "publishing" {
		t.Fatalf("status = %q, want publishing", event.Status)
	}
	if event.LeaseToken != "newer-publisher-token" {
		t.Fatalf("lease token = %q, newer publisher's token was overwritten", event.LeaseToken)
	}
	if event.PublishedAt != nil {
		t.Fatal("stale publisher incorrectly marked event as published")
	}
}

func TestOutboxConcurrentPublishersCannotClaimSameEvent(t *testing.T) {
	env := newOutboxTestEnvironment(t)
	id := env.seedOutboxEvent(t, nil)

	publishEntered := make(chan struct{}, 1)
	allowPublish := make(chan struct{})
	var releaseOnce sync.Once

	defer releaseOnce.Do(func() {
		close(allowPublish)
	})

	firstPublisher := env.publisher(func(
		context.Context,
		string,
		string,
		string,
		string,
		[]byte,
	) error {
		publishEntered <- struct{}{}
		<-allowPublish
		return nil
	})

	secondPublisher := env.publisher(func(
		context.Context,
		string,
		string,
		string,
		string,
		[]byte,
	) error {
		t.Error("second publisher unexpectedly published the same event")
		return nil
	})

	firstResult := make(chan error, 1)
	go func() {
		firstResult <- firstPublisher.PublishOne(context.Background())
	}()

	select {
	case <-publishEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("first publisher did not reach publish callback")
	}

	err := secondPublisher.PublishOne(context.Background())
	if !errors.Is(err, ErrNoPendingOutbox) {
		t.Fatalf("second publisher error = %v, want ErrNoPendingOutbox", err)
	}

	releaseOnce.Do(func() {
		close(allowPublish)
	})

	select {
	case err := <-firstResult:
		if err != nil {
			t.Fatalf("first publisher: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first publisher did not finish")
	}

	event := env.readEvent(t, id)
	if event.Status != "published" {
		t.Fatalf("status = %q, want published", event.Status)
	}
	if event.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", event.Attempts)
	}
}

func TestOutboxReleaseCapsRetryBackoffAtFiveMinutes(t *testing.T) {
	env := newOutboxTestEnvironment(t)

	token := "test-lease-token"
	id := env.seedOutboxEvent(t, bson.M{
		"status":         "publishing",
		"attempts":       99,
		"leaseToken":     token,
		"lockedAt":       time.Now().UTC(),
		"leaseExpiresAt": time.Now().UTC().Add(time.Minute),
	})

	event := env.readEvent(t, id)

	publisher := env.publisher(func(
		context.Context,
		string,
		string,
		string,
		string,
		[]byte,
	) error {
		return nil
	})

	before := time.Now().UTC()
	publisher.release(context.Background(), &event)
	after := time.Now().UTC()

	released := env.readEvent(t, id)

	if released.Status != "pending" {
		t.Fatalf("status = %q, want pending", released.Status)
	}
	if released.NextAttemptAt == nil {
		t.Fatal("nextAttemptAt was not set")
	}

	expectedMinimum := before.Add(299 * time.Second)
	expectedMaximum := after.Add(301 * time.Second)

	if released.NextAttemptAt.Before(expectedMinimum) ||
		released.NextAttemptAt.After(expectedMaximum) {
		t.Fatalf(
			"nextAttemptAt = %v, want approximately five minutes after release",
			*released.NextAttemptAt,
		)
	}

	if released.LeaseToken != "" ||
		released.LockedAt != nil ||
		released.LeaseExpiresAt != nil {
		t.Fatal("release did not clear lease fields")
	}
}
