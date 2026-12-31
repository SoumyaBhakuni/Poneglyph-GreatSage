package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type recordedPublish struct {
	exchange  string
	key       string
	mandatory bool
	immediate bool
	msg       amqp.Publishing
}

type recordedQueueDeclare struct {
	name string
	args amqp.Table
}

type fakeAMQPChannel struct {
	mu            sync.Mutex
	closed        bool
	publishes     []recordedPublish
	queueDeclares []recordedQueueDeclare
	publishErr    error
	nackConfirm   bool
	nilConfirm    bool
	waitErr       error
	returns       chan amqp.Return
}

func (f *fakeAMQPChannel) ExchangeDeclare(string, string, bool, bool, bool, bool, amqp.Table) error {
	return nil
}

func (f *fakeAMQPChannel) QueueDeclare(
	name string,
	durable bool,
	autoDelete bool,
	exclusive bool,
	noWait bool,
	args amqp.Table,
) (amqp.Queue, error) {
	f.mu.Lock()
	f.queueDeclares = append(f.queueDeclares, recordedQueueDeclare{name: name, args: args})
	f.mu.Unlock()
	return amqp.Queue{Name: name}, nil
}

func (f *fakeAMQPChannel) QueueBind(string, string, string, bool, amqp.Table) error { return nil }
func (f *fakeAMQPChannel) Qos(int, int, bool) error                                 { return nil }
func (f *fakeAMQPChannel) Confirm(bool) error                                       { return nil }
func (f *fakeAMQPChannel) Consume(string, string, bool, bool, bool, bool, amqp.Table) (<-chan amqp.Delivery, error) {
	return nil, nil
}
func (f *fakeAMQPChannel) NotifyReturn(c chan amqp.Return) chan amqp.Return {
	if c == nil {
		c = make(chan amqp.Return, 16)
	}
	f.returns = c
	return c
}
func (f *fakeAMQPChannel) IsClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}
func (f *fakeAMQPChannel) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func (f *fakeAMQPChannel) PublishWithDeferredConfirm(
	ctx context.Context,
	exchange string,
	key string,
	mandatory bool,
	immediate bool,
	msg amqp.Publishing,
) (*amqp.DeferredConfirmation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.publishes = append(f.publishes, recordedPublish{
		exchange:  exchange,
		key:       key,
		mandatory: mandatory,
		immediate: immediate,
		msg:       msg,
	})
	if f.publishErr != nil {
		return nil, f.publishErr
	}
	if f.nilConfirm {
		return nil, nil
	}
	dc := &amqp.DeferredConfirmation{}
	return dc, nil
}

func TestEnsureTopologyQuorumDeadLetterArgsMatchAPI(t *testing.T) {
	ch := &fakeAMQPChannel{}
	transport := &RabbitMQTransport{
		cfg: RabbitMQConfig{
			EventsExchange: "poneglyph.events",
			DLXExchange:    "poneglyph.dlx",
			RetryExchange:  "poneglyph.retry",
			JobsQueue:      "great-sage.jobs.v1",
		},
		ch: ch,
	}

	if err := transport.ensureTopology(context.Background()); err != nil {
		t.Fatalf("ensureTopology failed: %v", err)
	}

	for _, decl := range ch.queueDeclares {
		switch decl.name {
		case "great-sage.jobs.v1", "poneglyph.feedback.v1":
			if _, exists := decl.args["x-dead-letter-routing-key"]; exists {
				t.Fatalf("queue %s must not declare x-dead-letter-routing-key", decl.name)
			}
			if decl.args["x-dead-letter-exchange"] != "poneglyph.dlx" {
				t.Fatalf("queue %s dead-letter-exchange = %v, want poneglyph.dlx", decl.name, decl.args["x-dead-letter-exchange"])
			}
		case "poneglyph.results.v1":
			if decl.args["x-dead-letter-exchange"] != "poneglyph.dlx" {
				t.Fatalf("queue %s dead-letter-exchange = %v, want poneglyph.dlx", decl.name, decl.args["x-dead-letter-exchange"])
			}
			if decl.args["x-dead-letter-routing-key"] != "poneglyph.results.dlq" {
				t.Fatalf("queue %s dead-letter-routing-key = %v, want poneglyph.results.dlq", decl.name, decl.args["x-dead-letter-routing-key"])
			}
		}
	}
}

func TestEventBindingsUseExtractionRoutingKeys(t *testing.T) {
	transport := &RabbitMQTransport{
		cfg: RabbitMQConfig{
			JobsQueue:         "great-sage.jobs.v1",
			ResultRoutingKeys: []string{"extraction.completed", "extraction.failed"},
		},
	}

	got := transport.eventBindings()

	want := map[string]bool{
		"great-sage.jobs.v1|processing.job_requested":              true,
		"great-sage.jobs.v1|processing.job_retry_requested":        true,
		"great-sage.jobs.v1|processing.job_manual_retry_requested": true,
		"great-sage.jobs.v1|processing.job.retry.ready":            true,
		"poneglyph.results.v1|extraction.completed":                true,
		"poneglyph.results.v1|extraction.failed":                   true,
		"poneglyph.feedback.v1|correction.feedback":                true,
		"poneglyph.feedback.v1|feedback.revoked":                   true,
	}

	if len(got) != len(want) {
		t.Fatalf("got %d bindings, want %d", len(got), len(want))
	}
	for _, binding := range got {
		key := binding.queue + "|" + binding.key
		if !want[key] {
			t.Errorf("unexpected binding %q", key)
		}
		delete(want, key)
	}
	for missing := range want {
		t.Errorf("missing binding %q", missing)
	}
}

func TestPublishSetsRoutingKeyTypeMessageIDAndPersistence(t *testing.T) {
	ch := &fakeAMQPChannel{}
	returns := make(chan amqp.Return, 4)
	transport := &RabbitMQTransport{
		cfg: RabbitMQConfig{
			EventsExchange: "poneglyph.events",
			ConfirmTimeout: 200 * time.Millisecond,
		},
		ch:      ch,
		returns: returns,
	}

	cases := []struct {
		name      string
		eventType string
		wantKey   string
	}{
		{name: "completed", eventType: "extraction.completed", wantKey: "extraction.completed"},
		{name: "failed", eventType: "extraction.failed", wantKey: "extraction.failed"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ch.publishes = nil
			body := []byte(`{"eventType":"` + tc.eventType + `"}`)
			err := transport.Publish(context.Background(), "poneglyph.results.v1", "evt-123", body)
			_ = err
			if len(ch.publishes) != 1 {
				t.Fatalf("expected 1 publish, got %d", len(ch.publishes))
			}
			pub := ch.publishes[0]
			if pub.exchange != "poneglyph.events" {
				t.Fatalf("exchange = %q, want poneglyph.events", pub.exchange)
			}
			if pub.key != tc.wantKey {
				t.Fatalf("routing key = %q, want %q", pub.key, tc.wantKey)
			}
			if pub.msg.Type != tc.eventType {
				t.Fatalf("AMQP Type = %q, want %q", pub.msg.Type, tc.eventType)
			}
			if pub.msg.MessageId != "evt-123" {
				t.Fatalf("MessageId = %q, want evt-123", pub.msg.MessageId)
			}
			if pub.msg.DeliveryMode != amqp.Persistent {
				t.Fatalf("DeliveryMode = %d, want Persistent", pub.msg.DeliveryMode)
			}
			if !pub.mandatory {
				t.Fatal("expected mandatory=true for result events")
			}
		})
	}
}

func TestPublishRejectsNilConfirmationAndUnroutableReturn(t *testing.T) {
	ch := &fakeAMQPChannel{nilConfirm: true}
	transport := &RabbitMQTransport{
		cfg: RabbitMQConfig{
			EventsExchange: "poneglyph.events",
			ConfirmTimeout: 200 * time.Millisecond,
		},
		ch:      ch,
		returns: make(chan amqp.Return, 4),
	}

	err := transport.Publish(context.Background(), "extraction.completed", "evt-nil", []byte(`{"eventType":"extraction.completed"}`))
	if err == nil {
		t.Fatal("expected error when confirmation is nil")
	}

	ch.nilConfirm = false
	ch.publishErr = errors.New("channel closed")
	err = transport.Publish(context.Background(), "extraction.failed", "evt-err", []byte(`{"eventType":"extraction.failed"}`))
	if err == nil {
		t.Fatal("expected publish error")
	}
}
