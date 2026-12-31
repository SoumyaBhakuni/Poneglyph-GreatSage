package poneglyph

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestClient_GetProcessingInputAndControl(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Worker-Token"); got != "secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/internal/v1/documents/doc-1/processing-input":
			if r.Header.Get("X-Worker-ID") == "" || r.Header.Get("X-Job-Lease-Token") == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if r.URL.Query().Get("jobId") != "job-1" || r.URL.Query().Get("dispatchVersion") != "2" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(ProcessingInputResponse{
				DocumentID:      "doc-1",
				DownloadURL:     "https://example.invalid/doc.pdf",
				CurrentJobID:    "job-1",
				DispatchVersion: 2,
			})
		case "/internal/v1/processing-jobs/job-1/control":
			_ = json.NewEncoder(w).Encode(JobControlState{
				JobID:           "job-1",
				Status:          "processing",
				DispatchVersion: 2,
				LeaseValid:      true,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "secret-token", 5*time.Second)
	ctx := WithLease(context.Background(), "worker-1", "lease-1")

	input, err := client.GetProcessingInput(ctx, "doc-1", "job-1", 2)
	if err != nil {
		t.Fatalf("GetProcessingInput failed: %v", err)
	}
	if input.DocumentID != "doc-1" || input.DispatchVersion != 2 {
		t.Fatalf("unexpected input response: %+v", input)
	}

	ctrl, err := client.GetJobControl(ctx, "job-1")
	if err != nil {
		t.Fatalf("GetJobControl failed: %v", err)
	}
	if !ctrl.LeaseValid || ctrl.Status != "processing" {
		t.Fatalf("unexpected control state: %+v", ctrl)
	}
}
