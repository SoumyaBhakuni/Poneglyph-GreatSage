package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	RoutingKeyExtractionCompleted = "extraction.completed"
	RoutingKeyExtractionFailed    = "extraction.failed"
)

type RabbitMQConfig struct {
	URL               string
	EventsExchange    string
	DLXExchange       string
	RetryExchange     string
	JobsQueue         string
	ResultRoutingKey  string
	ResultRoutingKeys []string
	Prefetch          int
	JobTimeout        time.Duration
	ConfirmTimeout    time.Duration
	Logger            *slog.Logger
}

type amqpChannel interface {
	ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error
	Qos(prefetchCount, prefetchSize int, global bool) error
	Confirm(noWait bool) error
	PublishWithDeferredConfirm(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) (*amqp.DeferredConfirmation, error)
	Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error)
	NotifyReturn(c chan amqp.Return) chan amqp.Return
	IsClosed() bool
	Close() error
}

type amqpChannelAdapter struct {
	*amqp.Channel
}

func (a amqpChannelAdapter) PublishWithDeferredConfirm(
	ctx context.Context,
	exchange, key string,
	mandatory, immediate bool,
	msg amqp.Publishing,
) (*amqp.DeferredConfirmation, error) {
	_ = ctx
	return a.Channel.PublishWithDeferredConfirm(exchange, key, mandatory, immediate, msg)
}

type RabbitMQTransport struct {
	cfg     RabbitMQConfig
	conn    *amqp.Connection
	ch      amqpChannel
	returns chan amqp.Return
	mu      sync.Mutex
}

func DialRabbitMQ(
	ctx context.Context,
	cfg RabbitMQConfig,
) (*RabbitMQTransport, error) {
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
	if len(cfg.ResultRoutingKeys) == 0 {
		cfg.ResultRoutingKeys = []string{
			RoutingKeyExtractionCompleted,
			RoutingKeyExtractionFailed,
		}
	}
	if cfg.ResultRoutingKey == "" {
		cfg.ResultRoutingKey = RoutingKeyExtractionCompleted
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = 4
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 30 * time.Minute
	}
	if cfg.ConfirmTimeout <= 0 {
		cfg.ConfirmTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	conn, err := amqp.DialConfig(
		cfg.URL,
		amqp.Config{
			Heartbeat: 15 * time.Second,
			Locale:    "en_US",
		},
	)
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

	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("enable rabbitmq publisher confirms: %w", err)
	}

	returns := ch.NotifyReturn(make(chan amqp.Return, 16))

	t := &RabbitMQTransport{
		cfg:     cfg,
		conn:    conn,
		ch:      amqpChannelAdapter{Channel: ch},
		returns: returns,
	}

	if err := t.ensureTopology(ctx); err != nil {
		_ = t.Close()
		return nil, err
	}

	return t, nil
}

func quorumQueueArgs(dlxExchange, dlqRoutingKey string) amqp.Table {
	args := amqp.Table{
		"x-queue-type":           "quorum",
		"x-dead-letter-strategy": "at-least-once",
		"x-overflow":             "reject-publish",
		"x-dead-letter-exchange": dlxExchange,
	}
	if strings.TrimSpace(dlqRoutingKey) != "" {
		args["x-dead-letter-routing-key"] = dlqRoutingKey
	}
	return args
}

func (t *RabbitMQTransport) ensureTopology(_ context.Context) error {
	for _, exchange := range []struct {
		name string
		kind string
	}{
		{name: t.cfg.EventsExchange, kind: "topic"},
		{name: t.cfg.DLXExchange, kind: "direct"},
		{name: t.cfg.RetryExchange, kind: "direct"},
	} {
		if err := t.ch.ExchangeDeclare(exchange.name, exchange.kind, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare exchange %s: %w", exchange.name, err)
		}
	}

	queues := []struct {
		name          string
		dlqRoutingKey string
	}{
		{name: t.cfg.JobsQueue, dlqRoutingKey: ""},
		{name: "poneglyph.results.v1", dlqRoutingKey: "poneglyph.results.dlq"},
		{name: "poneglyph.feedback.v1", dlqRoutingKey: ""},
	}

	for _, q := range queues {
		args := quorumQueueArgs(t.cfg.DLXExchange, q.dlqRoutingKey)
		if _, err := t.ch.QueueDeclare(q.name, true, false, false, false, args); err != nil {
			return fmt.Errorf("declare quorum queue %s: %w", q.name, err)
		}
	}

	for _, dlqName := range []string{
		"great-sage.jobs.dlq",
		"poneglyph.results.dlq",
		"poneglyph.feedback.dlq",
	} {
		if _, err := t.ch.QueueDeclare(dlqName, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
			return fmt.Errorf("declare DLQ %s: %w", dlqName, err)
		}
		if err := t.ch.QueueBind(dlqName, dlqName, t.cfg.DLXExchange, false, nil); err != nil {
			return fmt.Errorf("bind DLQ %s: %w", dlqName, err)
		}
	}

	for _, binding := range t.eventBindings() {
		if err := t.ch.QueueBind(binding.queue, binding.key, t.cfg.EventsExchange, false, nil); err != nil {
			return fmt.Errorf("bind %s -> %s: %w", binding.queue, binding.key, err)
		}
	}

	return nil
}

type queueBinding struct {
	queue string
	key   string
}

func (t *RabbitMQTransport) eventBindings() []queueBinding {
	bindings := []queueBinding{
		{queue: t.cfg.JobsQueue, key: "processing.job_requested"},
		{queue: t.cfg.JobsQueue, key: "processing.job_retry_requested"},
		{queue: t.cfg.JobsQueue, key: "processing.job_manual_retry_requested"},
		{queue: t.cfg.JobsQueue, key: "processing.job.retry.ready"},
	}

	resultKeys := t.cfg.ResultRoutingKeys
	if len(resultKeys) == 0 {
		resultKeys = []string{RoutingKeyExtractionCompleted, RoutingKeyExtractionFailed}
	}
	seen := make(map[string]struct{}, len(resultKeys))
	for _, key := range resultKeys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		bindings = append(bindings, queueBinding{
			queue: "poneglyph.results.v1",
			key:   key,
		})
	}

	bindings = append(bindings,
		queueBinding{queue: "poneglyph.feedback.v1", key: "correction.feedback"},
		queueBinding{queue: "poneglyph.feedback.v1", key: "feedback.revoked"},
	)
	return bindings
}

func resolveResultRoutingKey(routingKey, eventType string) (string, string, error) {
	eventType = strings.TrimSpace(eventType)
	routingKey = strings.TrimSpace(routingKey)

	switch eventType {
	case RoutingKeyExtractionCompleted:
		if routingKey == "" || routingKey == "poneglyph.results.v1" {
			routingKey = RoutingKeyExtractionCompleted
		}
		if routingKey != RoutingKeyExtractionCompleted {
			return "", "", fmt.Errorf("routing key %q does not match event type %q", routingKey, eventType)
		}
		return routingKey, eventType, nil
	case RoutingKeyExtractionFailed:
		if routingKey == "" || routingKey == "poneglyph.results.v1" {
			routingKey = RoutingKeyExtractionFailed
		}
		if routingKey != RoutingKeyExtractionFailed {
			return "", "", fmt.Errorf("routing key %q does not match event type %q", routingKey, eventType)
		}
		return routingKey, eventType, nil
	default:
		if routingKey == RoutingKeyExtractionCompleted || routingKey == RoutingKeyExtractionFailed {
			return routingKey, routingKey, nil
		}
		return "", "", fmt.Errorf("unsupported result event type %q", eventType)
	}
}

func extractEventTypeFromBody(body []byte) string {
	var envelope struct {
		EventType string `json:"eventType"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return ""
	}
	return strings.TrimSpace(envelope.EventType)
}

func (t *RabbitMQTransport) Publish(
	ctx context.Context,
	routingKey string,
	eventID string,
	body []byte,
) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.ch == nil || t.ch.IsClosed() {
		return fmt.Errorf("rabbitmq channel is unavailable")
	}

	eventType := extractEventTypeFromBody(body)
	resolvedKey, amqpType, err := resolveResultRoutingKey(routingKey, eventType)
	if err != nil {
		return err
	}

	confirmTimeout := t.cfg.ConfirmTimeout
	if confirmTimeout <= 0 {
		confirmTimeout = 5 * time.Second
	}
	pubCtx, cancel := context.WithTimeout(ctx, confirmTimeout)
	defer cancel()

	for drained := false; !drained; {
		select {
		case <-t.returns:
		default:
			drained = true
		}
	}

	confirmation, err := t.ch.PublishWithDeferredConfirm(
		pubCtx,
		t.cfg.EventsExchange,
		resolvedKey,
		true,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Type:         amqpType,
			MessageId:    eventID,
			Timestamp:    time.Now().UTC(),
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("publish rabbitmq message %s: %w", eventID, err)
	}
	if confirmation == nil {
		return fmt.Errorf("rabbitmq did not provide publisher confirmation for %s", eventID)
	}

	acked, err := confirmation.WaitContext(pubCtx)
	if err != nil {
		return fmt.Errorf("wait for publisher confirmation %s: %w", eventID, err)
	}
	if !acked {
		return fmt.Errorf("rabbitmq negatively acknowledged message %s", eventID)
	}

	select {
	case returned, ok := <-t.returns:
		if ok {
			return fmt.Errorf(
				"rabbitmq returned unroutable message %s: code=%d text=%s",
				returned.MessageId,
				returned.ReplyCode,
				returned.ReplyText,
			)
		}
	default:
	}

	return nil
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

				permanent := isPermanentMessageError(handlerErr)
				if nackErr := msg.Nack(false, !permanent); nackErr != nil {
					return fmt.Errorf(
						"nack delivery %d after handler error %v: %w",
						msg.DeliveryTag,
						handlerErr,
						nackErr,
					)
				}

				if permanent {
					t.cfg.Logger.Warn(
						"job_delivery_dead_lettered",
						"message_id", msg.MessageId,
						"delivery_tag", msg.DeliveryTag,
						"error", handlerErr,
					)
				} else {
					t.cfg.Logger.Warn(
						"job_delivery_requeued",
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
		"http 400",
		"http 401",
		"http 403",
		"http 404",
		"http 409",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}
