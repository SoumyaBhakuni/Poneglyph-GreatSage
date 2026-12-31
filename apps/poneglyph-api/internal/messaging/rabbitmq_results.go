package messaging

import (
	"context"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	ResultsQueueName              = "poneglyph.results.v1"
	ResultsDLQName                = "poneglyph.results.dlq"
	ResultsDLXKey                 = "poneglyph.results.dlq"
	RoutingKeyExtractionCompleted = "extraction.completed"
	RoutingKeyExtractionFailed    = "extraction.failed"
)

// DeclareResultsTopology creates the durable quorum result queue, its dedicated
// dead-letter queue, and bindings for extraction.completed and extraction.failed.
func (r *RabbitMQ) DeclareResultsTopology(ctx context.Context) error {
	if err := r.ensureConnected(ctx); err != nil {
		return err
	}

	r.mu.Lock()
	conn := r.Connection
	closed := r.closed
	r.mu.Unlock()

	if closed || conn == nil || conn.IsClosed() {
		return fmt.Errorf("RabbitMQ connection is unavailable")
	}

	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open results topology channel: %w", err)
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(r.Exchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare result event exchange: %w", err)
	}
	if err := ch.ExchangeDeclare("poneglyph.dlx", "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare result dead-letter exchange: %w", err)
	}

	dlq, err := ch.QueueDeclare(
		ResultsDLQName,
		true, false, false, false,
		amqp.Table{"x-queue-type": "quorum"},
	)
	if err != nil {
		return fmt.Errorf("declare result DLQ: %w", err)
	}
	if err := ch.QueueBind(dlq.Name, ResultsDLXKey, "poneglyph.dlx", false, nil); err != nil {
		return fmt.Errorf("bind result DLQ: %w", err)
	}

	queue, err := ch.QueueDeclare(
		ResultsQueueName,
		true, false, false, false,
		amqp.Table{
			"x-queue-type":              "quorum",
			"x-dead-letter-exchange":    "poneglyph.dlx",
			"x-dead-letter-routing-key": ResultsDLXKey,
			"x-dead-letter-strategy":    "at-least-once",
			"x-overflow":                "reject-publish",
		},
	)
	if err != nil {
		return fmt.Errorf("declare result queue: %w", err)
	}

	for _, key := range []string{
		RoutingKeyExtractionCompleted,
		RoutingKeyExtractionFailed,
	} {
		if err := ch.QueueBind(queue.Name, key, r.Exchange, false, nil); err != nil {
			return fmt.Errorf("bind result queue to %s: %w", key, err)
		}
	}

	return nil
}

// NewConsumerChannel returns a dedicated channel for a long-running consumer.
func (r *RabbitMQ) NewConsumerChannel(ctx context.Context) (*amqp.Channel, error) {
	if err := r.ensureConnected(ctx); err != nil {
		return nil, err
	}

	r.mu.Lock()
	conn := r.Connection
	closed := r.closed
	r.mu.Unlock()

	if closed || conn == nil || conn.IsClosed() {
		return nil, fmt.Errorf("RabbitMQ connection is unavailable")
	}

	channel, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open dedicated consumer channel: %w", err)
	}
	return channel, nil
}
