package messaging

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRetryDispatcherResumesAfterConsumerChannelInterruption(t *testing.T) {
	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		t.Skip("set RABBITMQ_URL to run RabbitMQ integration tests")
	}

	suffix := bson.NewObjectID().Hex()
	rabbit, err := Connect(
		url,
		"poneglyph.dispatcher.test."+suffix,
		"poneglyph.dispatcher.test.processing."+suffix,
		"processing.dispatcher.test."+suffix,
	)
	if err != nil {
		t.Fatalf("connect to RabbitMQ: %v", err)
	}

	admin, err := rabbit.Connection.Channel()
	if err != nil {
		_ = rabbit.Close()
		t.Fatalf("open RabbitMQ admin channel: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	dispatcher := &RetryDispatcher{
		rabbit: rabbit,
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		dispatcher.Run(ctx)
	}()

	defer func() {
		cancel()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("retry dispatcher did not stop after cancellation")
		}

		_, _ = admin.QueueDelete(rabbit.Queue, false, false, false)
		_, _ = admin.QueueDelete(rabbit.RetryDelayQueue, false, false, false)
		_, _ = admin.QueueDelete(rabbit.RetryReadyQueue, false, false, false)
		_ = admin.ExchangeDelete(rabbit.Exchange, false, false)
		_ = admin.Close()
		_ = rabbit.Close()
	}()

	publishMalformed := func(messageID string) {
		t.Helper()

		publishCtx, publishCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer publishCancel()

		err := rabbit.PublishConfirmed(
			publishCtx,
			"processing.job_retry_requested",
			rabbit.RetryReadyRoutingKey,
			messageID,
			"",
			[]byte("{malformed-json"),
		)
		if err != nil {
			t.Fatalf("publish malformed retry event: %v", err)
		}
	}

	waitForQueueDrain := func(stage string) {
		t.Helper()

		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			state, err := admin.QueueInspect(rabbit.RetryReadyQueue)
			if err == nil && state.Messages == 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}

		state, err := admin.QueueInspect(rabbit.RetryReadyQueue)
		if err != nil {
			t.Fatalf("%s: inspect retry queue: %v", stage, err)
		}
		t.Fatalf("%s: retry queue did not drain; %d messages remain",
			stage, state.Messages)
	}

	t.Run("dispatcher consumes before interruption", func(t *testing.T) {
		publishMalformed("before-interruption-" + suffix)
		waitForQueueDrain("before interruption")
	})

	t.Run("dispatcher resumes after consumer channel closes", func(t *testing.T) {
		rabbit.mu.Lock()
		oldConsumer := rabbit.ConsumerChannel
		if oldConsumer == nil {
			rabbit.mu.Unlock()
			t.Fatal("consumer channel is nil")
		}

		err := oldConsumer.Close()
		rabbit.mu.Unlock()
		if err != nil {
			t.Fatalf("close dispatcher consumer channel: %v", err)
		}

		publishMalformed("after-interruption-" + suffix)
		waitForQueueDrain("after interruption")
	})
}
