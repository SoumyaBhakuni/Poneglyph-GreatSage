package messaging

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"poneglyph-api/internal/jobs"
	"poneglyph-api/internal/models"
)

type RetryDispatcher struct {
	jobs      *mongo.Collection
	documents *mongo.Collection
	rabbit    *RabbitMQ
	log       *slog.Logger
}

type retryPayload struct {
	JobID                 string `json:"jobId"`
	DocumentID            string `json:"documentId"`
	DispatchVersion       int64  `json:"dispatchVersion"`
	Attempt               int    `json:"attempt"`
	RequestedDocumentType string `json:"requestedDocumentType"`
}

type retryEnvelope struct {
	EventID               string        `json:"eventId"`
	EventType             string        `json:"eventType"`
	JobID                 string        `json:"jobId"`
	DocumentID            string        `json:"documentId"`
	DispatchVersion       int64         `json:"dispatchVersion"`
	Attempt               int           `json:"attempt"`
	RequestedDocumentType string        `json:"requestedDocumentType"`
	Payload               *retryPayload `json:"payload,omitempty"`
}

func (e *retryEnvelope) normalize() {
	if e.Payload == nil {
		return
	}
	if e.JobID == "" {
		e.JobID = e.Payload.JobID
	}
	if e.DocumentID == "" {
		e.DocumentID = e.Payload.DocumentID
	}
	if e.DispatchVersion == 0 {
		e.DispatchVersion = e.Payload.DispatchVersion
	}
	if e.Attempt == 0 {
		e.Attempt = e.Payload.Attempt
	}
	if e.RequestedDocumentType == "" {
		e.RequestedDocumentType = e.Payload.RequestedDocumentType
	}
}

func NewRetryDispatcher(
	db *mongo.Database,
	rabbit *RabbitMQ,
	log *slog.Logger,
) *RetryDispatcher {
	return &RetryDispatcher{
		jobs:      db.Collection("processing_jobs"),
		documents: db.Collection("documents"),
		rabbit:    rabbit,
		log:       log,
	}
}

func (d *RetryDispatcher) Run(ctx context.Context) {
	d.log.Info("Retry dispatcher starting")

	delay := time.Second

	for {
		if ctx.Err() != nil {
			d.log.Info("Retry dispatcher stopping")
			return
		}

		channel, err := d.rabbit.ConsumerChannelFor(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}

			d.log.Error(
				"Retry dispatcher could not obtain consumer channel",
				slog.String("error", err.Error()),
			)

			if !waitDispatcher(ctx, delay) {
				return
			}
			delay = nextDispatcherDelay(delay)
			continue
		}

		if err := channel.Qos(1, 0, false); err != nil {
			d.log.Error(
				"Failed to configure retry dispatcher QoS",
				slog.String("error", err.Error()),
			)
			d.rabbit.ResetConsumerChannel()

			if !waitDispatcher(ctx, delay) {
				return
			}
			delay = nextDispatcherDelay(delay)
			continue
		}

		deliveries, err := channel.Consume(
			d.rabbit.RetryReadyQueue,
			"poneglyph-retry-dispatcher",
			false,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			d.log.Error(
				"Failed to consume retry-ready queue",
				slog.String("error", err.Error()),
			)
			d.rabbit.ResetConsumerChannel()

			if !waitDispatcher(ctx, delay) {
				return
			}
			delay = nextDispatcherDelay(delay)
			continue
		}

		d.log.Info(
			"Retry dispatcher consuming",
			slog.String("queue", d.rabbit.RetryReadyQueue),
		)

		delay = time.Second
		channelFailed := false

		for !channelFailed {
			select {
			case <-ctx.Done():
				_ = channel.Cancel("poneglyph-retry-dispatcher", false)
				d.log.Info("Retry dispatcher stopped")
				return

			case delivery, ok := <-deliveries:
				if !ok {
					d.log.Warn("Retry dispatcher delivery channel closed")
					channelFailed = true
					break
				}

				d.handleDelivery(ctx, delivery)
			}
		}

		d.rabbit.ResetConsumerChannel()

		if !waitDispatcher(ctx, delay) {
			return
		}
		delay = nextDispatcherDelay(delay)
	}
}

func waitDispatcher(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextDispatcherDelay(current time.Duration) time.Duration {
	next := current * 2
	if next > 30*time.Second {
		return 30 * time.Second
	}
	return next
}

func (d *RetryDispatcher) handleDelivery(
	ctx context.Context,
	delivery amqp.Delivery,
) {
	var event retryEnvelope

	if err := json.Unmarshal(delivery.Body, &event); err != nil {
		d.log.Error(
			"Discarding malformed retry event",
			slog.String("error", err.Error()),
		)
		_ = delivery.Ack(false)
		return
	}
	event.normalize()

	jobID, err := bson.ObjectIDFromHex(event.JobID)
	if err != nil {
		d.discard(delivery, "invalid_job_id")
		return
	}

	documentID, err := bson.ObjectIDFromHex(event.DocumentID)
	if err != nil {
		d.discard(delivery, "invalid_document_id")
		return
	}

	if event.EventID == "" ||
		event.EventType != "processing.job_retry_requested" ||
		event.EventID != delivery.MessageId ||
		event.EventType != delivery.Type {
		d.log.Warn(
			"Discarding retry event with mismatched message identity",
			slog.String("messageId", delivery.MessageId),
		)
		_ = delivery.Ack(false)
		return
	}

	var job models.ProcessingJob

	err = d.jobs.FindOne(
		ctx,
		bson.M{"_id": jobID},
	).Decode(&job)

	if err == mongo.ErrNoDocuments {
		d.discard(delivery, "job_missing")
		return
	}

	if err != nil {
		d.retryLater(ctx, delivery, err)
		return
	}

	// Reject stale, cancelled, superseded, or already claimed jobs.
	if job.Status != jobs.StatusQueued ||
		job.CancelRequested ||
		job.DispatchVersion != event.DispatchVersion ||
		job.DocumentID != documentID ||
		job.Attempt != event.Attempt {
		d.discard(delivery, "job_no_longer_eligible")
		return
	}

	// Protect against an early retry delivery.
	if job.NextAttemptAt != nil &&
		time.Now().UTC().Before(*job.NextAttemptAt) {

		remaining := time.Until(*job.NextAttemptAt)
		milliseconds := (remaining + time.Millisecond - 1) /
			time.Millisecond

		expiration := fmt.Sprintf("%d", milliseconds)

		if err := d.rabbit.PublishConfirmed(
			ctx,
			event.EventType,
			d.rabbit.RetryDelayRoutingKey,
			event.EventID,
			expiration,
			delivery.Body,
		); err != nil {
			d.retryLater(ctx, delivery, err)
			return
		}

		if err := delivery.Ack(false); err != nil {
			d.log.Error(
				"Failed to acknowledge rescheduled retry",
				slog.String("eventId", event.EventID),
				slog.String("error", err.Error()),
			)
		}
		return
	}

	var document models.Document

	err = d.documents.FindOne(
		ctx,
		bson.M{
			"_id":            job.DocumentID,
			"currentJobId":   job.ID,
			"deletionStatus": "active",
		},
	).Decode(&document)

	if err == mongo.ErrNoDocuments {
		d.discard(delivery, "document_no_longer_active")
		return
	}

	if err != nil {
		d.retryLater(ctx, delivery, err)
		return
	}

	// Forward only after all MongoDB validation succeeds.
	// Reuse eventId so Great Sage can deduplicate deliveries.
	if err := d.rabbit.PublishConfirmed(
		ctx,
		event.EventType,
		d.rabbit.RoutingKey,
		event.EventID,
		"",
		delivery.Body,
	); err != nil {
		d.retryLater(ctx, delivery, err)
		return
	}

	if err := delivery.Ack(false); err != nil {
		d.log.Error(
			"Failed to acknowledge forwarded retry",
			slog.String("eventId", event.EventID),
			slog.String("error", err.Error()),
		)
		return
	}

	d.log.Info(
		"Retry event forwarded to Great Sage",
		slog.String("eventId", event.EventID),
		slog.String("jobId", event.JobID),
		slog.Int("attempt", event.Attempt),
	)
}

func (d *RetryDispatcher) discard(
	delivery amqp.Delivery,
	reason string,
) {
	d.log.Info(
		"Discarding stale retry event",
		slog.String("reason", reason),
		slog.String("messageId", delivery.MessageId),
	)

	if err := delivery.Ack(false); err != nil {
		d.log.Error(
			"Failed to acknowledge discarded retry event",
			slog.String("error", err.Error()),
		)
	}
}

func (d *RetryDispatcher) retryLater(
	ctx context.Context,
	delivery amqp.Delivery,
	cause error,
) {
	d.log.Error(
		"Retry dispatch failed; scheduling delayed retry",
		slog.String("messageId", delivery.MessageId),
		slog.String("error", cause.Error()),
	)

	retryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	err := d.rabbit.PublishConfirmed(
		retryCtx,
		delivery.Type,
		d.rabbit.RetryDelayRoutingKey,
		delivery.MessageId,
		"5000",
		delivery.Body,
	)

	if err != nil {
		d.log.Error(
			"Failed to schedule delayed retry; dead-lettering original",
			slog.String("messageId", delivery.MessageId),
			slog.String("error", err.Error()),
		)

		// Do not immediately requeue: that can create a hot loop.
		// The original message is retained in the configured DLQ.
		if nackErr := delivery.Nack(false, false); nackErr != nil {
			d.log.Error(
				"Failed to dead-letter retry event",
				slog.String("messageId", delivery.MessageId),
				slog.String("error", nackErr.Error()),
			)
		}
		return
	}

	if err := delivery.Ack(false); err != nil {
		d.log.Error(
			"Failed to acknowledge original after scheduling delayed retry",
			slog.String("messageId", delivery.MessageId),
			slog.String("error", err.Error()),
		)
	}
}
