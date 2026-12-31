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

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	publish := func(eventType, key, messageID string) error {
		return rabbit.PublishConfirmed(
			ctx,
			eventType,
			key,
			messageID,
			"",
			[]byte(`{"eventType":"`+eventType+`","test":true}`),
		)
	}

	t.Run("valid route receives confirmation", func(t *testing.T) {
		if err := publish("test.event", routingKey, "valid-"+suffix); err != nil {
			t.Fatalf("publish to bound route: %v", err)
		}
	})

	t.Run("completed and failed result events route to result bindings", func(t *testing.T) {
		ch, err := rabbit.NewConsumerChannel(ctx)
		if err != nil {
			t.Fatalf("open consumer channel: %v", err)
		}
		defer ch.Close()

		testQueue, err := ch.QueueDeclare(
			"",    // generated name
			false, // non-durable
			true,  // auto-delete
			true,  // exclusive
			false,
			nil,
		)
		if err != nil {
			t.Fatalf("declare isolated test queue: %v", err)
		}

		for _, key := range []string{
			RoutingKeyExtractionCompleted,
			RoutingKeyExtractionFailed,
		} {
			if err := ch.QueueBind(testQueue.Name, key, rabbit.Exchange, false, nil); err != nil {
				t.Fatalf("bind test queue to %s: %v", key, err)
			}
		}

		consumerTag := "test-results-" + suffix
		deliveries, err := ch.Consume(testQueue.Name, consumerTag, false, true, false, false, nil)
		if err != nil {
			t.Fatalf("consume %s: %v", testQueue.Name, err)
		}

		wantIDs := map[string]string{
			RoutingKeyExtractionCompleted + "-" + suffix: RoutingKeyExtractionCompleted,
			RoutingKeyExtractionFailed + "-" + suffix:    RoutingKeyExtractionFailed,
		}

		for _, tc := range []struct {
			eventType string
			key       string
		}{
			{eventType: RoutingKeyExtractionCompleted, key: RoutingKeyExtractionCompleted},
			{eventType: RoutingKeyExtractionFailed, key: RoutingKeyExtractionFailed},
		} {
			msgID := tc.eventType + "-" + suffix
			if err := publish(tc.eventType, tc.key, msgID); err != nil {
				t.Fatalf("publish %s: %v", tc.eventType, err)
			}
		}

		seen := map[string]string{}
		deadline := time.After(5 * time.Second)
		for len(seen) < len(wantIDs) {
			select {
			case msg, ok := <-deliveries:
				if !ok {
					t.Fatal("results deliveries channel closed")
				}
				if _, expected := wantIDs[msg.MessageId]; expected {
					seen[msg.MessageId] = msg.Type
				}
				_ = msg.Ack(false)
			case <-deadline:
				t.Fatalf("timed out waiting for result deliveries, got %v", seen)
			}
		}

		for msgID, wantType := range wantIDs {
			if got := seen[msgID]; got != wantType {
				t.Fatalf("message %s AMQP Type = %q, want %q", msgID, got, wantType)
			}
		}
	})

	t.Run("unroutable message is returned", func(t *testing.T) {
		err := publish("test.event", "unbound."+suffix, "unroutable-"+suffix)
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
		if err := publish("test.event", routingKey, "after-channel-close-"+suffix); err != nil {
			t.Fatalf("publish after channel closure: %v", err)
		}
		if rabbit.Channel == nil || rabbit.Channel == oldChannel {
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
		if newChannel == oldChannel || newChannel.IsClosed() {
			t.Fatal("consumer channel was not replaced cleanly")
		}
	})

	t.Run("closed connection is re-established", func(t *testing.T) {
		oldConnection := rabbit.Connection
		oldChannel := rabbit.Channel
		if err := oldConnection.Close(); err != nil {
			t.Fatalf("close RabbitMQ connection: %v", err)
		}
		if err := publish("test.event", routingKey, "after-connection-recovery-"+suffix); err != nil {
			t.Fatalf("publish after connection recovery: %v", err)
		}
		if rabbit.Connection == nil || rabbit.Connection == oldConnection || rabbit.Connection.IsClosed() {
			t.Fatal("RabbitMQ connection was not re-established")
		}
		if rabbit.Channel == nil || rabbit.Channel == oldChannel {
			t.Fatal("publisher channel was not recreated")
		}
		if rabbit.ConsumerChannel == nil || rabbit.ConsumerChannel.IsClosed() {
			t.Fatal("consumer channel was not restored")
		}
	})
}
