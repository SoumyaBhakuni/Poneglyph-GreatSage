package app

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/poneglyph"
)

func TestLeaseManager_AcquireHeartbeatAndStop(t *testing.T) {
	var heartbeats atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/v1/processing-jobs/job-1/start":
			_ = json.NewEncoder(w).Encode(poneglyph.StartJobResponse{LeaseToken: "tok-1"})
		case "/internal/v1/processing-jobs/job-1/heartbeat":
			heartbeats.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := poneglyph.NewClient(srv.URL, "worker-secret", 5*time.Second)
	mgr := NewLeaseManager(client, "worker-1", 25*time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))

	lease, workCtx, err := mgr.Acquire(context.Background(), "job-1", 1)
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	if lease.Token != "tok-1" {
		t.Fatalf("Token = %q, want tok-1", lease.Token)
	}

	time.Sleep(70 * time.Millisecond)
	if lostErr := lease.StopHeartbeat(); lostErr != nil {
		t.Fatalf("unexpected LostError: %v", lostErr)
	}
	if workCtx.Err() == nil {
		t.Fatal("expected workCtx to be cancelled after StopHeartbeat")
	}
	if heartbeats.Load() < 1 {
		t.Fatalf("expected at least 1 heartbeat, got %d", heartbeats.Load())
	}
}

func TestLeaseManager_HeartbeatFailureCancelsWorkContext(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/v1/processing-jobs/job-2/start":
			_ = json.NewEncoder(w).Encode(poneglyph.StartJobResponse{LeaseToken: "tok-2"})
		case "/internal/v1/processing-jobs/job-2/heartbeat":
			w.WriteHeader(http.StatusConflict)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := poneglyph.NewClient(srv.URL, "worker-secret", 5*time.Second)
	mgr := NewLeaseManager(client, "worker-1", 20*time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))

	lease, workCtx, err := mgr.Acquire(context.Background(), "job-2", 1)
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}

	select {
	case <-workCtx.Done():
	case <-time.After(1 * time.Second):
		t.Fatal("expected workCtx to cancel on heartbeat failure")
	}

	if err := lease.StopHeartbeat(); err == nil {
		t.Fatal("expected non-nil LostError after heartbeat failure")
	}
}
