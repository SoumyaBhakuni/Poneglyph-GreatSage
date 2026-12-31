package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type recordedRelayPublish struct {
	routingKey string
	eventID    string
	body       []byte
}

type fakePublisher struct {
	mu        sync.Mutex
	failIDs   map[string]error
	published []recordedRelayPublish
}

func (f *fakePublisher) Publish(_ context.Context, routingKey, eventID string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.failIDs[eventID]; ok {
		return err
	}
	f.published = append(f.published, recordedRelayPublish{
		routingKey: routingKey,
		eventID:    eventID,
		body:       append([]byte(nil), body...),
	})
	return nil
}

func TestHealthHandler_EndpointsWithoutPool(t *testing.T) {
	h := NewHealthHandler(nil, "test-ver")
	mux := http.NewServeMux()
	h.Register(mux)

	healthReq := httptest.NewRequest(http.MethodGet, "/health", nil)
	healthRec := httptest.NewRecorder()
	mux.ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("expected /health 200, got %d", healthRec.Code)
	}

	readyReq := httptest.NewRequest(http.MethodGet, "/ready", nil)
	readyRec := httptest.NewRecorder()
	mux.ServeHTTP(readyRec, readyReq)
	if readyRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /ready 503 when pool is nil, got %d", readyRec.Code)
	}
}

func TestOutboxRelay_FlushNilStoreIsSafe(t *testing.T) {
	pub := &fakePublisher{failIDs: map[string]error{"evt-1": errors.New("boom")}}
	relay := NewOutboxRelay(nil, pub, slog.Default(), 0, 0)
	relay.flushOnce(context.Background())
	if len(pub.published) != 0 {
		t.Fatalf("expected 0 published events, got %d", len(pub.published))
	}
}
