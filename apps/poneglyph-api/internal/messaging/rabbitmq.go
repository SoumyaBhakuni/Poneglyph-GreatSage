package messaging

import (
	"context"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQ struct {
	Connection    *amqp.Connection
	Channel       *amqp.Channel
	Confirmations <-chan amqp.Confirmation

	Exchange   string
	Queue      string
	RoutingKey string

	publishMu sync.Mutex
}

func Connect(
	url string,
	exchange string,
	queue string,
	routingKey string,
) (*RabbitMQ, error) {
	conn, err := amqp.DialConfig(url, amqp.Config{
		Heartbeat: 10 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open RabbitMQ channel: %w", err)
	}

	cleanup := func() {
		_ = ch.Close()
		_ = conn.Close()
	}

	if err := ch.ExchangeDeclare(
		exchange, "topic", true, false, false, false, nil,
	); err != nil {
		cleanup()
		return nil, fmt.Errorf("declare exchange: %w", err)
	}

	q, err := ch.QueueDeclare(
		queue, true, false, false, false,
		amqp.Table{"x-queue-type": "quorum"},
	)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("declare queue: %w", err)
	}

	if err := ch.QueueBind(
		q.Name, routingKey, exchange, false, nil,
	); err != nil {
		cleanup()
		return nil, fmt.Errorf("bind queue: %w", err)
	}

	if err := ch.Confirm(false); err != nil {
		cleanup()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}

	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))

	return &RabbitMQ{
		Connection:    conn,
		Channel:       ch,
		Confirmations: confirms,
		Exchange:      exchange,
		Queue:         queue,
		RoutingKey:    routingKey,
	}, nil
}

func (r *RabbitMQ) PublishConfirmed(
	ctx context.Context,
	eventType string,
	body []byte,
) error {
	r.publishMu.Lock()
	defer r.publishMu.Unlock()

	if r.Connection == nil || r.Connection.IsClosed() {
		return fmt.Errorf("RabbitMQ connection is closed")
	}

	err := r.Channel.PublishWithContext(
		ctx,
		r.Exchange,
		r.RoutingKey,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Type:         eventType,
			Timestamp:    time.Now().UTC(),
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("publish RabbitMQ message: %w", err)
	}

	select {
	case confirmation, ok := <-r.Confirmations:
		if !ok {
			return fmt.Errorf("RabbitMQ confirmation channel closed")
		}
		if !confirmation.Ack {
			return fmt.Errorf("RabbitMQ negatively acknowledged message")
		}
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *RabbitMQ) Close() error {
	if r == nil {
		return nil
	}

	var firstErr error

	if r.Channel != nil {
		if err := r.Channel.Close(); err != nil {
			firstErr = err
		}
	}

	if r.Connection != nil {
		if err := r.Connection.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}
