package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/database"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/llm"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/pdf"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/processing"
	contracts "github.com/SoumyaBhakuni/poneglyph-great-sage/packages/shared-contracts/generated/go"
)

type stubPipeline struct {
	res *processing.Result
	err error
}

func (s *stubPipeline) Run(_ context.Context, _ string, _ processing.JobRequest) (*processing.Result, error) {
	return s.res, s.err
}

type stubLLM struct {
	resp llm.StructuredResponse
	err  error
}

func (s *stubLLM) GenerateStructuredOutput(_ context.Context, _ llm.StructuredRequest) (llm.StructuredResponse, error) {
	return s.resp, s.err
}

type recordingRunStore struct {
	records []database.RunRecord
}

func (r *recordingRunStore) UpsertRun(_ context.Context, rec database.RunRecord) error {
	r.records = append(r.records, rec)
	return nil
}

type recordingCommitter struct {
	inbox  []database.InboxRecord
	outbox []database.OutboxRecord
	dup    bool
	err    error
}

func (c *recordingCommitter) RecordInboxAndOutbox(_ context.Context, inbox database.InboxRecord, outbox database.OutboxRecord) (bool, error) {
	if c.err != nil {
		return false, c.err
	}
	c.inbox = append(c.inbox, inbox)
	c.outbox = append(c.outbox, outbox)
	return c.dup, nil
}

func mustEnvelopeJSON(t *testing.T, eventID, eventType, jobID, docID string, dispatchVersion, attempt int) []byte {
	t.Helper()
	raw, err := json.Marshal(contracts.Envelope{
		EventID:       eventID,
		EventType:     eventType,
		SchemaVersion: contracts.SchemaVersionV1,
		Source:        "poneglyph-api",
		CorrelationID: "corr-1",
		Payload: map[string]any{
			"jobId":                 jobID,
			"documentId":            docID,
			"dispatchVersion":       dispatchVersion,
			"attempt":               attempt,
			"requestedDocumentType": "bill",
		},
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return raw
}

func TestJobProcessor_CompletedEventAndRouting(t *testing.T) {
	runs := &recordingRunStore{}
	store := &recordingCommitter{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	proc := NewJobProcessor(
		JobProcessorOptions{
			WorkerID:             "worker-1",
			ModelName:            "qwen2.5:7b",
			PromptVersion:        "v1",
			ResultRoutingKey:     "poneglyph.results.v1",
			ConfiguredTrainingOK: true,
		},
		&stubPipeline{
			res: &processing.Result{
				DocumentSHA256: "sha-abc",
				NormalizedText: "Invoice #100 Total Due: $50.00",
				Inspection:     &pdf.DocumentInspection{PageCount: 1},
			},
		},
		&stubLLM{
			resp: llm.StructuredResponse{
				Provider:     "local",
				ModelVersion: "qwen2.5:7b",
				OutputSHA256: "out-sha-1",
				Parsed:       map[string]any{"total": "50.00"},
			},
		},
		runs,
		store,
		logger,
	)

	raw := mustEnvelopeJSON(t, "evt-1", contracts.EventProcessingJobRequested, "job-1", "doc-1", 1, 1)
	dup, err := proc.HandleEnvelope(context.Background(), raw)
	if err != nil {
		t.Fatalf("HandleEnvelope failed: %v", err)
	}
	if dup {
		t.Fatal("expected first delivery not to be duplicate")
	}
	if len(store.outbox) != 1 {
		t.Fatalf("expected 1 outbox record, got %d", len(store.outbox))
	}
	out := store.outbox[0]
	if out.EventType != contracts.EventExtractionCompleted {
		t.Fatalf("EventType = %q, want %q", out.EventType, contracts.EventExtractionCompleted)
	}
	if out.RoutingKey != contracts.EventExtractionCompleted {
		t.Fatalf("RoutingKey = %q, want %q", out.RoutingKey, contracts.EventExtractionCompleted)
	}
	if out.EventID != "evt-done-evt-1" {
		t.Fatalf("EventID = %q, want evt-done-evt-1", out.EventID)
	}
	completed, ok := out.Payload.(contracts.ExtractionCompletedPayload)
	if !ok {
		t.Fatalf("payload type = %T, want ExtractionCompletedPayload", out.Payload)
	}
	if completed.ProcessingRunID != "run-job-1-v1-a1" {
		t.Fatalf("ProcessingRunID = %q, want run-job-1-v1-a1", completed.ProcessingRunID)
	}
	if runs.records[len(runs.records)-1].Status != "completed" {
		t.Fatalf("final run status = %q, want completed", runs.records[len(runs.records)-1].Status)
	}
}

func TestJobProcessor_FailedEventAndRouting(t *testing.T) {
	runs := &recordingRunStore{}
	store := &recordingCommitter{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	proc := NewJobProcessor(
		JobProcessorOptions{
			WorkerID:         "worker-1",
			ResultRoutingKey: "poneglyph.results.v1",
		},
		&stubPipeline{
			err: &processing.StageError{
				Stage:     processing.StageInspectPDF,
				Code:      "PDF_ENCRYPTED",
				Message:   "encrypted pdf",
				Retryable: false,
			},
		},
		nil,
		runs,
		store,
		logger,
	)

	raw := mustEnvelopeJSON(t, "evt-2", contracts.EventProcessingJobRetryRequested, "job-2", "doc-2", 2, 2)
	_, err := proc.HandleEnvelope(context.Background(), raw)
	if err != nil {
		t.Fatalf("HandleEnvelope failed: %v", err)
	}
	if len(store.outbox) != 1 {
		t.Fatalf("expected 1 outbox record, got %d", len(store.outbox))
	}
	out := store.outbox[0]
	if out.EventType != contracts.EventExtractionFailed {
		t.Fatalf("EventType = %q, want %q", out.EventType, contracts.EventExtractionFailed)
	}
	if out.RoutingKey != contracts.EventExtractionFailed {
		t.Fatalf("RoutingKey = %q, want %q", out.RoutingKey, contracts.EventExtractionFailed)
	}
	if out.EventID != "evt-fail-evt-2" {
		t.Fatalf("EventID = %q, want evt-fail-evt-2", out.EventID)
	}
}

func TestJobProcessor_DuplicateAndCancelledContext(t *testing.T) {
	store := &recordingCommitter{dup: true}
	proc := NewJobProcessor(JobProcessorOptions{WorkerID: "worker-1"}, &stubPipeline{
		res: &processing.Result{NormalizedText: "text"},
	}, nil, nil, store, slog.New(slog.NewTextHandler(io.Discard, nil)))

	raw := mustEnvelopeJSON(t, "evt-dup", contracts.EventProcessingJobRequested, "job-1", "doc-1", 1, 1)
	dup, err := proc.HandleEnvelope(context.Background(), raw)
	if err != nil || !dup {
		t.Fatalf("expected duplicate=true, err=nil; got dup=%v err=%v", dup, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = proc.HandleEnvelope(ctx, raw)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
