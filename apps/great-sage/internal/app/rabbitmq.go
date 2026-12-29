package app

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQConfig struct {
	URL              string
	EventsExchange   string
	DLXExchange      string
	RetryExchange    string
	JobsQueue        string
	ResultRoutingKey string
	Prefetch         int
	JobTimeout       time.Duration
	Logger           *slog.Logger
}

type RabbitMQTransport struct {
	cfg  RabbitMQConfig
	conn *amqp.Connection
	ch   *amqp.Channel
	mu   sync.Mutex
}

func DialRabbitMQ(ctx context.Context, cfg RabbitMQConfig) (*RabbitMQTransport, error) {
	if cfg.EventsExchange == "" {
		cfg.EventsExchange = "poneglyph.events"
	}
	if cfg.DLXExchange == "" {
		cfg.DLXExchange = "poneglyph.dlx"
	}
	if cfg.RetryExchange == "" {
		cfg.RetryExchange = "poneglyph.retry"
	}
	if cfg.JobsQueue == "" {
		cfg.JobsQueue = "great-sage.jobs.v1"
	}
	if cfg.ResultRoutingKey == "" {
		cfg.ResultRoutingKey = "poneglyph.results.v1"
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = 4
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 30 * time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	conn, err := amqp.DialConfig(cfg.URL, amqp.Config{
		Heartbeat: 15 * time.Second,
		Locale:    "en_US",
	})
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open rabbitmq channel: %w", err)
	}

	if err := ch.Qos(cfg.Prefetch, 0, false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("set rabbitmq qos: %w", err)
	}

	t := &RabbitMQTransport{
		cfg:  cfg,
		conn: conn,
		ch:   ch,
	}

	if err := t.ensureTopology(ctx); err != nil {
		_ = t.Close()
		return nil, err
	}

	return t, nil
}

func (t *RabbitMQTransport) ensureTopology(_ context.Context) error {
	for _, ex := range []struct {
		name string
		kind string
	}{
		{t.cfg.EventsExchange, "topic"},
		{t.cfg.DLXExchange, "direct"},
		{t.cfg.RetryExchange, "direct"},
	} {
		if err := t.ch.ExchangeDeclare(
			ex.name,
			ex.kind,
			true,
			false,
			false,
			false,
			nil,
		); err != nil {
			return fmt.Errorf("declare exchange %s: %w", ex.name, err)
		}
	}

	quorumArgs := amqp.Table{
		"x-queue-type":              "quorum",
		"x-dead-letter-strategy":    "at-least-once",
		"x-overflow":                "reject-publish",
		"x-dead-letter-exchange":    t.cfg.DLXExchange,
		"x-dead-letter-routing-key": "great-sage.jobs.dlq",
	}

	for _, q := range []string{
		t.cfg.JobsQueue,
		"poneglyph.results.v1",
		"poneglyph.feedback.v1",
	} {
		if _, err := t.ch.QueueDeclare(
			q,
			true,
			false,
			false,
			false,
			quorumArgs,
		); err != nil {
			return fmt.Errorf("declare quorum queue %s: %w", q, err)
		}
	}

	for _, dlq := range []string{
		"great-sage.jobs.dlq",
		"poneglyph.results.dlq",
		"poneglyph.feedback.dlq",
	} {
		if _, err := t.ch.QueueDeclare(
			dlq,
			true,
			false,
			false,
			false,
			amqp.Table{"x-queue-type": "quorum"},
		); err != nil {
			return fmt.Errorf("declare dlq %s: %w", dlq, err)
		}

		if err := t.ch.QueueBind(
			dlq,
			dlq,
			t.cfg.DLXExchange,
			false,
			nil,
		); err != nil {
			return fmt.Errorf("bind dlq %s: %w", dlq, err)
		}
	}

	for _, binding := range t.eventBindings() {
		if err := t.ch.QueueBind(
			binding.queue,
			binding.key,
			t.cfg.EventsExchange,
			false,
			nil,
		); err != nil {
			return fmt.Errorf(
				"bind %s -> %s: %w",
				binding.queue,
				binding.key,
				err,
			)
		}
	}

	return nil
}

type queueBinding struct {
	queue string
	key   string
}

func (t *RabbitMQTransport) eventBindings() []queueBinding {
	return []queueBinding{
		{t.cfg.JobsQueue, "processing.job_requested"},
		{t.cfg.JobsQueue, "processing.job_retry_requested"},
		{t.cfg.JobsQueue, "processing.job_manual_retry_requested"},
		{t.cfg.JobsQueue, "processing.job.retry.ready"},
		{"poneglyph.results.v1", t.cfg.ResultRoutingKey},
		{"poneglyph.feedback.v1", "correction.feedback"},
		{"poneglyph.feedback.v1", "feedback.revoked"},
	}
}

func (t *RabbitMQTransport) Publish(
	ctx context.Context,
	routingKey string,
	eventID string,
	body []byte,
) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	return t.ch.PublishWithContext(
		pubCtx,
		t.cfg.EventsExchange,
		routingKey,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    eventID,
			Timestamp:    time.Now().UTC(),
			Body:         body,
		},
	)
}

func (t *RabbitMQTransport) ConsumeJobs(
	ctx context.Context,
	consumerTag string,
	handler func(context.Context, []byte) error,
) error {
	deliveries, err := t.ch.Consume(
		t.cfg.JobsQueue,
		consumerTag,
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("consume %s: %w", t.cfg.JobsQueue, err)
	}

	t.cfg.Logger.Info(
		"rabbitmq_consumer_registered",
		"queue", t.cfg.JobsQueue,
		"consumer_tag", consumerTag,
		"prefetch", t.cfg.Prefetch,
	)

	for {
		select {
		case <-ctx.Done():
			return nil

		case msg, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("rabbitmq deliveries channel closed")
			}

			jobCtx, cancel := context.WithTimeout(ctx, t.cfg.JobTimeout)
			started := time.Now()

			t.cfg.Logger.Info(
				"job_delivery_received",
				"message_id", msg.MessageId,
				"delivery_tag", msg.DeliveryTag,
				"redelivered", msg.Redelivered,
				"body_bytes", len(msg.Body),
			)

			handlerErr := handler(jobCtx, msg.Body)
			cancel()

			if handlerErr != nil {
				t.cfg.Logger.Error(
					"job_processing_failed",
					"message_id", msg.MessageId,
					"delivery_tag", msg.DeliveryTag,
					"duration_ms", time.Since(started).Milliseconds(),
					"error", handlerErr,
				)

				// Contract/validation failures are permanent and must go to the
				// configured DLQ. Operational failures are requeued for recovery.
				permanent := isPermanentMessageError(handlerErr)
				if nackErr := msg.Nack(false, !permanent); nackErr != nil {
					return fmt.Errorf(
						"nack delivery %d after handler error %v: %w",
						msg.DeliveryTag, handlerErr, nackErr,
					)
				}
				if permanent {
					t.cfg.Logger.Warn("job_delivery_dead_lettered",
						"message_id", msg.MessageId,
						"delivery_tag", msg.DeliveryTag,
						"error", handlerErr,
					)
				} else {
					t.cfg.Logger.Warn("job_delivery_requeued",
						"message_id", msg.MessageId,
						"delivery_tag", msg.DeliveryTag,
					)
				}
				continue
			}

			if ackErr := msg.Ack(false); ackErr != nil {
				return fmt.Errorf("ack delivery %d: %w", msg.DeliveryTag, ackErr)
			}

			t.cfg.Logger.Info(
				"job_delivery_acknowledged",
				"message_id", msg.MessageId,
				"delivery_tag", msg.DeliveryTag,
				"duration_ms", time.Since(started).Milliseconds(),
			)
		}
	}
}

func (t *RabbitMQTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	var firstErr error

	if t.ch != nil {
		if err := t.ch.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if t.conn != nil {
		if err := t.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

// isPermanentMessageError identifies malformed or unsupported messages that
// cannot succeed if delivered again. Other errors remain retryable.
func isPermanentMessageError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{
		"decode event envelope",
		"event envelope missing",
		"unsupported eventtype",
		"dispatch payload missing",
		"invalid dispatch",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}
