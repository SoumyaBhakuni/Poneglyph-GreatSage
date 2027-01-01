package messaging

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/repository"
)

type resultEnvelope struct {
	EventID       string         `json:"eventId"`
	EventType     string         `json:"eventType"`
	SchemaVersion string         `json:"schemaVersion"`
	Source        string         `json:"source"`
	OccurredAt    time.Time      `json:"occurredAt"`
	CorrelationID string         `json:"correlationId"`
	Payload       map[string]any `json:"payload"`
}

type ResultConsumer struct {
	rabbit *RabbitMQ
	repo   *repository.ExtractionResultEventRepository
	log    *slog.Logger
}

func NewResultConsumer(
	rabbit *RabbitMQ,
	repo *repository.ExtractionResultEventRepository,
	log *slog.Logger,
) *ResultConsumer {
	return &ResultConsumer{
		rabbit: rabbit,
		repo:   repo,
		log:    log,
	}
}

func (c *ResultConsumer) Run(ctx context.Context) {
	delay := time.Second

	for ctx.Err() == nil {
		channel, err := c.rabbit.NewConsumerChannel(ctx)
		if err != nil {
			if c.log != nil {
				c.log.Error("result consumer could not open channel", "error", err)
			}
			if !waitDispatcher(ctx, delay) {
				return
			}
			delay = nextDispatcherDelay(delay)
			continue
		}

		if err := channel.Qos(1, 0, false); err != nil {
			_ = channel.Close()
			if !waitDispatcher(ctx, delay) {
				return
			}
			delay = nextDispatcherDelay(delay)
			continue
		}

		deliveries, err := channel.Consume(
			ResultsQueueName,
			"poneglyph-result-consumer",
			false,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			_ = channel.Close()
			if !waitDispatcher(ctx, delay) {
				return
			}
			delay = nextDispatcherDelay(delay)
			continue
		}

		delay = time.Second
		channelFailed := false

		for !channelFailed {
			select {
			case <-ctx.Done():
				_ = channel.Cancel("poneglyph-result-consumer", false)
				_ = channel.Close()
				return

			case delivery, ok := <-deliveries:
				if !ok {
					channelFailed = true
					break
				}
				c.handleDelivery(ctx, delivery)
			}
		}

		_ = channel.Close()
		if !waitDispatcher(ctx, delay) {
			return
		}
		delay = nextDispatcherDelay(delay)
	}
}

func (c *ResultConsumer) handleDelivery(
	ctx context.Context,
	delivery amqp.Delivery,
) {
	var envelope resultEnvelope
	if err := json.Unmarshal(delivery.Body, &envelope); err != nil {
		c.reject(delivery, "malformed result envelope", err)
		return
	}

	if envelope.EventID == "" ||
		delivery.MessageId == "" ||
		delivery.Type == "" ||
		envelope.EventID != delivery.MessageId ||
		envelope.EventType != delivery.Type {
		c.reject(
			delivery,
			"result message identity mismatch",
			fmt.Errorf(
				"envelope=(id=%q,type=%q) amqp=(id=%q,type=%q)",
				envelope.EventID,
				envelope.EventType,
				delivery.MessageId,
				delivery.Type,
			),
		)
		return
	}

	if envelope.EventType != "extraction.completed" &&
		envelope.EventType != "extraction.failed" {
		c.reject(
			delivery,
			"unsupported result event",
			fmt.Errorf("unsupported event type %q", envelope.EventType),
		)
		return
	}

	if envelope.Payload == nil {
		c.reject(delivery, "missing result payload", fmt.Errorf("payload is nil"))
		return
	}

	persistCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	duplicate, err := c.repo.Persist(
		persistCtx,
		repository.ResultEventInput{
			EventID:       envelope.EventID,
			EventType:     envelope.EventType,
			SchemaVersion: envelope.SchemaVersion,
			Source:        envelope.Source,
			CorrelationID: envelope.CorrelationID,
			OccurredAt:    envelope.OccurredAt,
			Payload:       bson.M(envelope.Payload),
		},
	)
	if err != nil {
		// Do not hot-loop on a database or validation error. Rejected messages
		// are retained in the dedicated result DLQ for inspection/replay.
		c.reject(delivery, "result persistence rejected", err)
		return
	}

	if err := delivery.Ack(false); err != nil {
		if c.log != nil {
			c.log.Error(
				"failed to acknowledge result event",
				"event_id", envelope.EventID,
				"error", err,
			)
		}
		return
	}

	if c.log != nil {
		c.log.Info(
			"result_event_persisted",
			"event_id", envelope.EventID,
			"event_type", envelope.EventType,
			"duplicate", duplicate,
			"job_id", envelope.Payload["jobId"],
		)
	}
}

func (c *ResultConsumer) reject(
	delivery amqp.Delivery,
	message string,
	err error,
) {
	if c.log != nil {
		c.log.Error(
			message,
			"message_id", delivery.MessageId,
			"event_type", delivery.Type,
			"error", err,
		)
	}
	if nackErr := delivery.Nack(false, false); nackErr != nil && c.log != nil {
		c.log.Error(
			"failed to dead-letter rejected result event",
			"message_id", delivery.MessageId,
			"error", nackErr,
		)
	}
}
