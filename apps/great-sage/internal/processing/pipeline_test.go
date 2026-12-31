package processing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/poneglyph"
)

func TestNewPipelineAppliesRequiredProcessingDefaults(t *testing.T) {
	p := NewPipeline(Options{}, nil)

	if p.opts.MaxFileSize != 50*1024*1024 {
		t.Fatalf("MaxFileSize = %d, want 50 MiB", p.opts.MaxFileSize)
	}
	if p.opts.MaxPageCount != 500 {
		t.Fatalf("MaxPageCount = %d, want 500", p.opts.MaxPageCount)
	}
	if p.opts.TempRoot != filepath.Join(filepath.Clean(filepath.Dir(t.TempDir())), "") && p.opts.TempRoot == "" {
		t.Fatal("TempRoot must not be empty")
	}
	if p.opts.InspectTime != 30*time.Second ||
		p.opts.ExtractTime != 60*time.Second ||
		p.opts.OCRPageTime != 15*time.Second ||
		p.opts.DownloadTime != 60*time.Second {
		t.Fatal("pipeline stage timeout defaults were not applied")
	}
}

func TestPipeline_RejectsInvalidRequestAndCancelledContext(t *testing.T) {
	p := NewPipeline(Options{TempRoot: t.TempDir()}, nil)

	_, err := p.Run(context.Background(), "run-0", JobRequest{})
	var stageErr *StageError
	if !errors.As(err, &stageErr) || stageErr.Stage != StageValidateJob || stageErr.Retryable {
		t.Fatalf("expected non-retryable validation StageError, got %+v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = p.Run(ctx, "run-c", JobRequest{JobID: "job-c", DocumentID: "doc-c"})
	if !errors.As(err, &stageErr) || stageErr.Code != "CONTEXT_CANCELLED" {
		t.Fatalf("expected CONTEXT_CANCELLED StageError, got %+v", err)
	}
}

func TestPipeline_RejectsInvalidPDFBytesEndToEnd(t *testing.T) {
	badPDF := []byte("not a real pdf document")
	sum := sha256.Sum256(badPDF)
	shaHex := hex.EncodeToString(sum[:])

	var serverURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/v1/processing-jobs/job-bad/control":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jobId":           "job-bad",
				"status":          "processing",
				"dispatchVersion": 1,
				"cancelRequested": false,
				"leaseValid":      true,
			})
		case "/internal/v1/documents/doc-bad/processing-input":
			if r.Header.Get("X-Worker-ID") == "" || r.Header.Get("X-Job-Lease-Token") == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(poneglyph.ProcessingInputResponse{
				DocumentID:      "doc-bad",
				DownloadURL:     serverURL + "/artifact.pdf",
				SHA256:          shaHex,
				CurrentJobID:    "job-bad",
				DispatchVersion: 1,
			})
		case "/artifact.pdf":
			_, _ = w.Write(badPDF)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	serverURL = srv.URL

	client := poneglyph.NewClient(srv.URL, "token", 5*time.Second)
	p := NewPipeline(Options{
		WorkerID:      "worker-test",
		TempRoot:      t.TempDir(),
		MaxFileSize:   1024 * 1024,
		MaxPageCount:  50,
		PopplerDir:    "/usr/bin",
		TesseractPath: "tesseract",
		OCRLanguages:  []string{"eng"},
	}, client)

	ctx := poneglyph.WithLease(context.Background(), "worker-test", "lease-test-1")
	_, err := p.Run(ctx, "run-1", JobRequest{
		JobID:           "job-bad",
		DocumentID:      "doc-bad",
		DispatchVersion: 1,
		Attempt:         1,
	})
	if err == nil {
		t.Fatal("expected StageError for invalid PDF")
	}

	var stageErr *StageError
	if !errors.As(err, &stageErr) {
		t.Fatalf("expected *StageError, got %T: %v", err, err)
	}
	if stageErr.Stage != StageDownloadDocument || stageErr.Code != "INVALID_PDF_HEADER" || stageErr.Retryable {
		t.Fatalf("unexpected StageError: %+v", stageErr)
	}
}
