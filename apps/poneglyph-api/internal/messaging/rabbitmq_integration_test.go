package messaging

import (
	"context"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRabbitMQLiveBrokerReliability(t *testing.T) {
	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		t.Skip("set RABBITMQ_URL to run RabbitMQ integration tests")
	}

	suffix := bson.NewObjectID().Hex()
	exchange := "poneglyph.test." + suffix
	queue := "poneglyph.test.processing." + suffix
	routingKey := "processing.test." + suffix

	rabbit, err := Connect(url, exchange, queue, routingKey)
	if err != nil {
		t.Fatalf("connect to RabbitMQ: %v", err)
	}

	defer func() {
		if rabbit.Connection != nil && !rabbit.Connection.IsClosed() {
			admin, err := rabbit.Connection.Channel()
			if err == nil {
				_, _ = admin.QueueDelete(rabbit.Queue, false, false, false)
				_, _ = admin.QueueDelete(rabbit.RetryDelayQueue, false, false, false)
				_, _ = admin.QueueDelete(rabbit.RetryReadyQueue, false, false, false)
				_ = admin.ExchangeDelete(rabbit.Exchange, false, false)
				_ = admin.Close()
			}
		}

		_ = rabbit.Close()
	}()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	publish := func(key, messageID string) error {
		return rabbit.PublishConfirmed(
			ctx,
			"test.event",
			key,
			messageID,
			"",
			[]byte(`{"test":true}`),
		)
	}

	t.Run("valid route receives confirmation", func(t *testing.T) {
		if err := publish(routingKey, "valid-"+suffix); err != nil {
			t.Fatalf("publish to bound route: %v", err)
		}
	})

	t.Run("unroutable message is returned", func(t *testing.T) {
		err := publish("unbound."+suffix, "unroutable-"+suffix)
		if err == nil {
			t.Fatal("expected unroutable publish to return an error")
		}

		t.Logf("unroutable publish correctly rejected: %v", err)
	})

	t.Run("publisher channel is replaced after closure", func(t *testing.T) {
		oldChannel := rabbit.Channel

		if oldChannel == nil {
			t.Fatal("publisher channel is nil before test")
		}

		if err := oldChannel.Close(); err != nil {
			t.Fatalf("close publisher channel: %v", err)
		}

		if err := publish(routingKey, "after-channel-close-"+suffix); err != nil {
			t.Fatalf("publish after channel closure: %v", err)
		}

		if rabbit.Channel == nil {
			t.Fatal("replacement publisher channel is nil")
		}

		if rabbit.Channel == oldChannel {
			t.Fatal("publisher channel was not replaced")
		}
	})

	t.Run("consumer channel is replaced after closure", func(t *testing.T) {
		oldChannel := rabbit.ConsumerChannel

		if oldChannel == nil {
			t.Fatal("consumer channel is nil before test")
		}

		if err := oldChannel.Close(); err != nil {
			t.Fatalf("close consumer channel: %v", err)
		}

		newChannel, err := rabbit.ConsumerChannelFor(ctx)
		if err != nil {
			t.Fatalf("restore consumer channel: %v", err)
		}

		if newChannel == oldChannel {
			t.Fatal("consumer channel was not replaced")
		}

		if newChannel.IsClosed() {
			t.Fatal("replacement consumer channel is closed")
		}
	})

	t.Run("closed connection is re-established", func(t *testing.T) {
		oldConnection := rabbit.Connection
		oldChannel := rabbit.Channel

		if err := oldConnection.Close(); err != nil {
			t.Fatalf("close RabbitMQ connection: %v", err)
		}

		if err := publish(
			routingKey,
			"after-connection-recovery-"+suffix,
		); err != nil {
			t.Fatalf("publish after connection recovery: %v", err)
		}

		if rabbit.Connection == nil || rabbit.Connection == oldConnection {
			t.Fatal("RabbitMQ connection was not replaced")
		}

		if rabbit.Connection.IsClosed() {
			t.Fatal("replacement RabbitMQ connection is closed")
		}

		if rabbit.Channel == nil || rabbit.Channel == oldChannel {
			t.Fatal("publisher channel was not recreated")
		}

		if rabbit.ConsumerChannel == nil ||
			rabbit.ConsumerChannel.IsClosed() {
			t.Fatal("consumer channel was not restored")
		}
	})
}
