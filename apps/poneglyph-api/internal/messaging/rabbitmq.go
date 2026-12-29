package messaging

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	RetryDelayRoutingKey = "processing.job.retry.delay"
	RetryReadyRoutingKey = "processing.job.retry.ready"

	initialReconnectDelay = time.Second
	maxReconnectDelay     = 30 * time.Second
)

type RabbitMQ struct {
	Connection      *amqp.Connection
	Channel         *amqp.Channel
	ConsumerChannel *amqp.Channel

	Exchange   string
	Queue      string
	RoutingKey string

	RetryDelayQueue      string
	RetryReadyQueue      string
	RetryDelayRoutingKey string
	RetryReadyRoutingKey string

	Returns <-chan amqp.Return

	url string

	mu     sync.Mutex
	closed bool
}

func Connect(
	url string,
	exchange string,
	queue string,
	routingKey string,
) (*RabbitMQ, error) {
	r := &RabbitMQ{
		url:                  url,
		Exchange:             exchange,
		Queue:                queue,
		RoutingKey:           routingKey,
		RetryDelayQueue:      queue + ".retry.delay",
		RetryReadyQueue:      queue + ".retry.ready",
		RetryDelayRoutingKey: RetryDelayRoutingKey,
		RetryReadyRoutingKey: RetryReadyRoutingKey,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := r.ensureConnected(ctx); err != nil {
		return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	return r, nil
}

func (r *RabbitMQ) dialLocked() error {
	dialer := &net.Dialer{Timeout: 5 * time.Second}

	conn, err := amqp.DialConfig(r.url, amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial:      dialer.Dial,
	})
	if err != nil {
		return fmt.Errorf("dial RabbitMQ: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("open RabbitMQ publisher channel: %w", err)
	}

	cleanup := func() {
		_ = ch.Close()
		_ = conn.Close()
	}

	if err := ch.ExchangeDeclare(
		r.Exchange, "topic", true, false, false, false, nil,
	); err != nil {
		cleanup()
		return fmt.Errorf("declare exchange: %w", err)
	}
	if err := ch.ExchangeDeclare(
		"poneglyph.dlx", "direct", true, false, false, false, nil,
	); err != nil {
		cleanup()
		return fmt.Errorf("declare dead-letter exchange: %w", err)
	}

	mainQueue, err := ch.QueueDeclare(
		r.Queue, true, false, false, false,
		amqp.Table{
			"x-queue-type":              "quorum",
			"x-dead-letter-exchange":    "poneglyph.dlx",
			"x-dead-letter-routing-key": "great-sage.jobs.dlq",
			"x-dead-letter-strategy":    "at-least-once",
			"x-overflow":                "reject-publish",
		},
	)
	if err != nil {
		cleanup()
		return fmt.Errorf("declare main queue: %w", err)
	}

	for _, key := range []string{
		r.RoutingKey,
		"processing.job_requested",
		"processing.job_retry_requested",
		"processing.job_manual_retry_requested",
		RetryReadyRoutingKey,
	} {
		if err := ch.QueueBind(mainQueue.Name, key, r.Exchange, false, nil); err != nil {
			cleanup()
			return fmt.Errorf("bind main queue to %s: %w", key, err)
		}
	}

	delayQueue, err := ch.QueueDeclare(
		r.RetryDelayQueue,
		true, false, false, false,
		amqp.Table{
			"x-queue-type":              "quorum",
			"x-dead-letter-exchange":    r.Exchange,
			"x-dead-letter-routing-key": r.RetryReadyRoutingKey,
			"x-dead-letter-strategy":    "at-least-once",
			"x-overflow":                "reject-publish",
		},
	)
	if err != nil {
		cleanup()
		return fmt.Errorf("declare retry delay queue: %w", err)
	}

	readyQueue, err := ch.QueueDeclare(
		r.RetryReadyQueue,
		true, false, false, false,
		amqp.Table{"x-queue-type": "quorum"},
	)
	if err != nil {
		cleanup()
		return fmt.Errorf("declare retry ready queue: %w", err)
	}

	if err := ch.QueueBind(
		delayQueue.Name,
		r.RetryDelayRoutingKey,
		r.Exchange,
		false,
		nil,
	); err != nil {
		cleanup()
		return fmt.Errorf("bind retry delay queue: %w", err)
	}

	if err := ch.QueueBind(
		readyQueue.Name,
		r.RetryReadyRoutingKey,
		r.Exchange,
		false,
		nil,
	); err != nil {
		cleanup()
		return fmt.Errorf("bind retry ready queue: %w", err)
	}

	if err := ch.Confirm(false); err != nil {
		cleanup()
		return fmt.Errorf("enable publisher confirms: %w", err)
	}

	consumer, err := conn.Channel()
	if err != nil {
		cleanup()
		return fmt.Errorf("open consumer channel: %w", err)
	}

	r.Connection = conn
	r.Channel = ch
	r.ConsumerChannel = consumer
	r.Returns = ch.NotifyReturn(make(chan amqp.Return, 10))

	return nil
}

// ensureConnected coordinates recovery for both publisher and consumer
// channels. It never republishes a message; callers decide how to retry
// operations whose outcome may be ambiguous.
func (r *RabbitMQ) ensureConnected(ctx context.Context) error {
	delay := initialReconnectDelay

	for {
		r.mu.Lock()

		if r.closed {
			r.mu.Unlock()
			return fmt.Errorf("RabbitMQ client is closed")
		}

		if r.Connection != nil && !r.Connection.IsClosed() {
			if r.Channel == nil || r.Channel.IsClosed() {
				if err := r.openPublisherChannelLocked(); err != nil {
					r.closeConnectionLocked()
					r.mu.Unlock()

					if err := waitReconnect(ctx, delay); err != nil {
						return err
					}
					delay = nextReconnectDelay(delay)
					continue
				}
			}

			if r.ConsumerChannel == nil || r.ConsumerChannel.IsClosed() {
				ch, err := r.Connection.Channel()
				if err == nil {
					r.ConsumerChannel = ch
				} else {
					r.closeConnectionLocked()
				}
			}

			if r.Connection != nil && !r.Connection.IsClosed() &&
				r.Channel != nil && !r.Channel.IsClosed() &&
				r.ConsumerChannel != nil && !r.ConsumerChannel.IsClosed() {
				r.mu.Unlock()
				return nil
			}
		} else {
			r.closeConnectionLocked()
		}

		err := r.dialLocked()
		r.mu.Unlock()

		if err == nil {
			return nil
		}

		if waitErr := waitReconnect(ctx, delay); waitErr != nil {
			return fmt.Errorf("RabbitMQ reconnect cancelled after error %v: %w", err, waitErr)
		}

		delay = nextReconnectDelay(delay)
	}
}

func (r *RabbitMQ) openPublisherChannelLocked() error {
	if r.Connection == nil || r.Connection.IsClosed() {
		return fmt.Errorf("RabbitMQ connection is unavailable")
	}

	ch, err := r.Connection.Channel()
	if err != nil {
		return fmt.Errorf("open replacement publisher channel: %w", err)
	}

	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return fmt.Errorf("enable publisher confirms: %w", err)
	}

	old := r.Channel
	r.Channel = ch
	r.Returns = ch.NotifyReturn(make(chan amqp.Return, 10))

	if old != nil && !old.IsClosed() {
		_ = old.Close()
	}

	return nil
}

func (r *RabbitMQ) closeConnectionLocked() {
	if r.ConsumerChannel != nil {
		_ = r.ConsumerChannel.Close()
	}
	if r.Channel != nil {
		_ = r.Channel.Close()
	}
	if r.Connection != nil {
		_ = r.Connection.Close()
	}

	r.ConsumerChannel = nil
	r.Channel = nil
	r.Connection = nil
	r.Returns = nil
}

func waitReconnect(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nextReconnectDelay(current time.Duration) time.Duration {
	next := current * 2
	if next > maxReconnectDelay {
		return maxReconnectDelay
	}
	return next
}

// ConsumerChannelFor returns a usable consumer channel, reconnecting and
// recreating channels when necessary.
func (r *RabbitMQ) ConsumerChannelFor(ctx context.Context) (*amqp.Channel, error) {
	if err := r.ensureConnected(ctx); err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return nil, fmt.Errorf("RabbitMQ client is closed")
	}
	if r.ConsumerChannel == nil || r.ConsumerChannel.IsClosed() {
		return nil, fmt.Errorf("RabbitMQ consumer channel became unavailable")
	}

	return r.ConsumerChannel, nil
}

// ResetConsumerChannel retires a failed consumer channel so the next
// ConsumerChannelFor call can create a fresh one or reconnect.
func (r *RabbitMQ) ResetConsumerChannel() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.ConsumerChannel != nil {
		_ = r.ConsumerChannel.Close()
	}
	r.ConsumerChannel = nil

	if r.Connection == nil || r.Connection.IsClosed() {
		r.closeConnectionLocked()
	}
}

func (r *RabbitMQ) PublishConfirmed(
	ctx context.Context,
	eventType string,
	routingKey string,
	messageID string,
	expiration string,
	body []byte,
) error {
	if err := r.ensureConnected(ctx); err != nil {
		return fmt.Errorf("ensure RabbitMQ connection: %w", err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return fmt.Errorf("RabbitMQ client is closed")
	}
	if r.Connection == nil || r.Connection.IsClosed() {
		return fmt.Errorf("RabbitMQ connection closed before publish")
	}
	if r.Channel == nil || r.Channel.IsClosed() {
		if err := r.openPublisherChannelLocked(); err != nil {
			return fmt.Errorf("restore publisher channel: %w", err)
		}
	}

	confirmation, err := r.Channel.PublishWithDeferredConfirm(
		r.Exchange,
		routingKey,
		true,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Type:         eventType,
			MessageId:    messageID,
			Timestamp:    time.Now().UTC(),
			Expiration:   expiration,
			Body:         body,
		},
	)
	if err != nil {
		_ = r.openPublisherChannelLocked()
		return fmt.Errorf("publish RabbitMQ message: %w", err)
	}

	if confirmation == nil {
		_ = r.openPublisherChannelLocked()
		return fmt.Errorf("RabbitMQ did not provide a publisher confirmation")
	}

	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		// The broker may have accepted the message. Retire this channel,
		// return the error, and let the outbox retry with the same event ID.
		_ = r.openPublisherChannelLocked()
		return fmt.Errorf("wait for publisher confirmation: %w", err)
	}

	if !acked {
		return fmt.Errorf("RabbitMQ negatively acknowledged message %s", messageID)
	}

	select {
	case returned, ok := <-r.Returns:
		if ok {
			return fmt.Errorf(
				"RabbitMQ returned message %s: code=%d text=%s exchange=%s routingKey=%s",
				returned.MessageId,
				returned.ReplyCode,
				returned.ReplyText,
				returned.Exchange,
				returned.RoutingKey,
			)
		}
	default:
	}

	return nil
}

func (r *RabbitMQ) Close() error {
	if r == nil {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return nil
	}

	r.closed = true

	var firstErr error

	if r.ConsumerChannel != nil && !r.ConsumerChannel.IsClosed() {
		if err := r.ConsumerChannel.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if r.Channel != nil && !r.Channel.IsClosed() {
		if err := r.Channel.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if r.Connection != nil && !r.Connection.IsClosed() {
		if err := r.Connection.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	r.ConsumerChannel = nil
	r.Channel = nil
	r.Connection = nil
	r.Returns = nil

	return firstErr
}
