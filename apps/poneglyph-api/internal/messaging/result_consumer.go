package messaging

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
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
	rabbit       *RabbitMQ
	repo         *repository.ExtractionResultEventRepository
	resultsRepo  *repository.ExtractionResultRepository
	log          *slog.Logger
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

func (c *ResultConsumer) WithCanonicalResults(
	repo *repository.ExtractionResultRepository,
) *ResultConsumer {
	c.resultsRepo = repo
	return c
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

	var canonicalID string
	var canonicalVersion int
	if envelope.EventType == "extraction.completed" && c.resultsRepo != nil && !duplicate {
		input, mapErr := mapCompletedPayloadToCanonicalInput(envelope)
		if mapErr != nil {
			c.reject(delivery, "invalid completed extraction payload", mapErr)
			return
		}
		record, upErr := c.resultsRepo.UpsertFromCompletedEvent(persistCtx, input)
		if upErr != nil {
			c.reject(delivery, "canonical extraction persistence failed", upErr)
			return
		}
		canonicalID = record.ID.Hex()
		canonicalVersion = record.Version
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
			"canonical_result_id", canonicalID,
			"canonical_version", canonicalVersion,
		)
	}
}

func mapCompletedPayloadToCanonicalInput(
	envelope resultEnvelope,
) (repository.UpsertCanonicalExtractionInput, error) {
	payload := envelope.Payload

	jobHex := stringField(payload, "jobId")
	jobID, err := bson.ObjectIDFromHex(jobHex)
	if err != nil {
		return repository.UpsertCanonicalExtractionInput{}, fmt.Errorf("invalid jobId: %w", err)
	}

	docHex := stringField(payload, "documentId")
	docID, err := bson.ObjectIDFromHex(docHex)
	if err != nil {
		return repository.UpsertCanonicalExtractionInput{}, fmt.Errorf("invalid documentId: %w", err)
	}

	runID := strings.TrimSpace(stringField(payload, "processingRunId"))
	if runID == "" {
		return repository.UpsertCanonicalExtractionInput{}, fmt.Errorf("processingRunId is required")
	}

	originalOutput := mapField(payload, "originalAiOutput")
	if originalOutput == nil {
		originalOutput = mapField(payload, "result")
	}
	if originalOutput == nil {
		originalOutput = mapField(payload, "extraction")
	}
	if originalOutput == nil {
		return repository.UpsertCanonicalExtractionInput{}, fmt.Errorf("originalAiOutput is required")
	}

	schemaVersion := strings.TrimSpace(stringField(payload, "schemaVersion"))
	if schemaVersion == "" {
		schemaVersion = envelope.SchemaVersion
	}

	eligibleForTraining, _ := payload["eligibleForTraining"].(bool)

	var evidence []models.ExtractionEvidence
	if rawEvidence, ok := payload["evidence"].([]any); ok && len(rawEvidence) > 0 {
		rawBytes, err := json.Marshal(rawEvidence)
		if err == nil {
			_ = json.Unmarshal(rawBytes, &evidence)
		}
	}

	return repository.UpsertCanonicalExtractionInput{
		DocumentID:          docID,
		JobID:               jobID,
		ProcessingRunID:     runID,
		WorkerID:            strings.TrimSpace(stringField(payload, "workerId")),
		DocumentType:        strings.TrimSpace(stringField(payload, "documentType")),
		SchemaVersion:       schemaVersion,
		ModelVersion:        strings.TrimSpace(stringField(payload, "modelVersion")),
		PromptVersion:       strings.TrimSpace(stringField(payload, "promptVersion")),
		OriginalAIOutput:    bson.M(originalOutput),
		Evidence:            evidence,
		Status:              "pending_review",
		EligibleForTraining: eligibleForTraining,
		OccurredAt:          envelope.OccurredAt,
	}, nil
}

func stringField(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, _ := v.(string)
	return s
}

func mapField(m map[string]any, key string) map[string]any {
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	out, _ := v.(map[string]any)
	return out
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