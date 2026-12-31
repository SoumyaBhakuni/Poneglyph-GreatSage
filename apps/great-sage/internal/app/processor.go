package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/database"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/extraction"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/llm"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/poneglyph"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/processing"
	contracts "github.com/SoumyaBhakuni/poneglyph-great-sage/packages/shared-contracts/generated/go"
)

type JobProcessorOptions struct {
	WorkerID             string
	ModelName            string
	PromptVersion        string
	ResultRoutingKey     string
	ConfiguredTrainingOK bool
	AllowCloudAI         bool
	DatabaseTimeout      time.Duration
	HeartbeatInterval    time.Duration
}

type PipelineRunner interface {
	Run(ctx context.Context, runID string, req processing.JobRequest) (*processing.Result, error)
}

type RunRecorder interface {
	UpsertRun(ctx context.Context, rec database.RunRecord) error
}

type InboxOutboxCommitter interface {
	RecordInboxAndOutbox(ctx context.Context, inbox database.InboxRecord, outbox database.OutboxRecord) (bool, error)
}

type LeaseClient interface {
	Start(ctx context.Context, jobID string, workerID string, dispatchVersion int64) (string, error)
	Heartbeat(ctx context.Context, jobID string, workerID string, leaseToken string) error
	Complete(ctx context.Context, jobID string, workerID string, leaseToken string) error
	Fail(ctx context.Context, jobID string, workerID string, leaseToken string, errorCode string, errorMessage string) (*poneglyph.LifecycleResponse, error)
}

type JobProcessor struct {
	opts       JobProcessorOptions
	pipeline   PipelineRunner
	leases     LeaseClient
	llm        llm.LLMProvider
	runs       RunRecorder
	inboxStore InboxOutboxCommitter
	logger     *slog.Logger
}

func NewJobProcessor(
	opts JobProcessorOptions,
	pipeline PipelineRunner,
	provider llm.LLMProvider,
	runs RunRecorder,
	inboxStore InboxOutboxCommitter,
	logger *slog.Logger,
	leases ...LeaseClient,
) *JobProcessor {
	if strings.TrimSpace(opts.PromptVersion) == "" {
		opts.PromptVersion = "v1"
	}
	if strings.TrimSpace(opts.ResultRoutingKey) == "" {
		opts.ResultRoutingKey = contracts.EventExtractionCompleted
	}
	if opts.DatabaseTimeout <= 0 {
		opts.DatabaseTimeout = 10 * time.Second
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = 30 * time.Second
	}
	var leaseClient LeaseClient
	if len(leases) > 0 {
		leaseClient = leases[0]
	}
	return &JobProcessor{
		opts:       opts,
		pipeline:   pipeline,
		leases:     leaseClient,
		llm:        provider,
		runs:       runs,
		inboxStore: inboxStore,
		logger:     logger,
	}
}

func routingKeyForEvent(eventType, configured string) string {
	switch eventType {
	case contracts.EventExtractionCompleted:
		return contracts.EventExtractionCompleted
	case contracts.EventExtractionFailed:
		return contracts.EventExtractionFailed
	default:
		if strings.TrimSpace(configured) != "" {
			return configured
		}
		return eventType
	}
}

func (p *JobProcessor) HandleEnvelope(ctx context.Context, raw []byte) (alreadyProcessed bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, fmt.Errorf("context cancelled before handling envelope: %w", err)
	}

	var env contracts.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return false, fmt.Errorf("decode event envelope: %w", err)
	}
	if strings.TrimSpace(env.EventID) == "" {
		return false, fmt.Errorf("event envelope missing eventId")
	}

	switch env.EventType {
	case contracts.EventProcessingJobRequested,
		contracts.EventProcessingJobRetryRequested,
		contracts.EventProcessingJobManualRetryRequested:
	default:
		return false, fmt.Errorf("unsupported eventType %q", env.EventType)
	}

	payloadBytes, err := json.Marshal(env.Payload)
	if err != nil {
		return false, fmt.Errorf("marshal dispatch payload: %w", err)
	}
	var dispatch contracts.ProcessingJobDispatchPayload
	if err := json.Unmarshal(payloadBytes, &dispatch); err != nil {
		return false, fmt.Errorf("decode dispatch payload: %w", err)
	}
	if strings.TrimSpace(dispatch.JobID) == "" || strings.TrimSpace(dispatch.DocumentID) == "" {
		return false, fmt.Errorf("dispatch payload missing jobId or documentId")
	}

	runID := fmt.Sprintf("run-%s-v%d-a%d", dispatch.JobID, dispatch.DispatchVersion, dispatch.Attempt)
	now := time.Now().UTC()

	if p.logger != nil {
		p.logger.Info("job_processing_started",
			"event_id", env.EventID,
			"event_type", env.EventType,
			"job_id", dispatch.JobID,
			"document_id", dispatch.DocumentID,
			"run_id", runID,
			"attempt", dispatch.Attempt,
			"dispatch_version", dispatch.DispatchVersion,
			"worker_id", p.opts.WorkerID,
		)
	}

	var leaseToken string
	if p.leases != nil {
		leaseToken, err = p.leases.Start(ctx, dispatch.JobID, p.opts.WorkerID, int64(dispatch.DispatchVersion))
		if err != nil {
			return false, fmt.Errorf("job lease acquisition rejected: %w", err)
		}
		ctx = poneglyph.WithLease(ctx, p.opts.WorkerID, leaseToken)
	}

	stopHeartbeat := p.startHeartbeatLoop(ctx, dispatch.JobID, leaseToken)
	defer stopHeartbeat()

	if p.runs != nil {
		if err := p.upsertRun(ctx, database.RunRecord{
			ID:                    runID,
			JobID:                 dispatch.JobID,
			DocumentID:            dispatch.DocumentID,
			DispatchVersion:       dispatch.DispatchVersion,
			Attempt:               dispatch.Attempt,
			WorkerID:              p.opts.WorkerID,
			RequestedDocumentType: dispatch.RequestedDocumentType,
			Status:                "running",
			StartedAt:             &now,
		}); err != nil {
			return false, fmt.Errorf("persist running processing run %s: %w", runID, err)
		}
	}

	schemaVer := contracts.SchemaVersionV1
	if strings.TrimSpace(env.SchemaVersion) != "" {
		schemaVer = env.SchemaVersion
	}

	inboxRec := database.InboxRecord{
		EventID:       env.EventID,
		EventType:     env.EventType,
		SchemaVersion: schemaVer,
		CorrelationID: env.CorrelationID,
		Payload:       env,
	}

	pipelineStarted := time.Now()
	if p.logger != nil {
		p.logger.Info("pipeline_started", "job_id", dispatch.JobID, "run_id", runID)
	}

	var res *processing.Result
	if p.pipeline != nil {
		res, err = p.pipeline.Run(ctx, runID, processing.JobRequest{
			EventType:             env.EventType,
			JobID:                 dispatch.JobID,
			DocumentID:            dispatch.DocumentID,
			DispatchVersion:       int64(dispatch.DispatchVersion),
			Attempt:               dispatch.Attempt,
			RequestedDocumentType: dispatch.RequestedDocumentType,
			CorrelationID:         env.CorrelationID,
		})
	} else {
		err = errors.New("processing pipeline is nil")
	}

	if p.logger != nil {
		if err != nil {
			p.logger.Error("pipeline_failed",
				"job_id", dispatch.JobID,
				"run_id", runID,
				"duration_ms", time.Since(pipelineStarted).Milliseconds(),
				"error", err,
			)
		} else {
			pageCount := 0
			ocrPages := 0
			if res != nil {
				pageCount = len(res.Pages)
				ocrPages = len(res.OCRPagesAttempted)
			}
			p.logger.Info("pipeline_completed",
				"job_id", dispatch.JobID,
				"run_id", runID,
				"duration_ms", time.Since(pipelineStarted).Milliseconds(),
				"page_count", pageCount,
				"ocr_pages", ocrPages,
			)
		}
	}

	if err != nil {
		stage := processing.StageValidateJob
		code := "PROCESSING_FAILED"
		retryable := true

		var stageErr *processing.StageError
		if errors.As(err, &stageErr) {
			stage = stageErr.Stage
			code = stageErr.Code
			retryable = stageErr.Retryable
		}

		if p.leases != nil && leaseToken != "" {
			if _, failErr := p.leases.Fail(ctx, dispatch.JobID, p.opts.WorkerID, leaseToken, code, err.Error()); failErr != nil && p.logger != nil {
				p.logger.Warn("lease_fail_report_failed", "job_id", dispatch.JobID, "error", failErr)
			}
		}

		done := time.Now().UTC()
		if p.runs != nil {
			if dbErr := p.upsertRun(ctx, database.RunRecord{
				ID:                    runID,
				JobID:                 dispatch.JobID,
				DocumentID:            dispatch.DocumentID,
				DispatchVersion:       dispatch.DispatchVersion,
				Attempt:               dispatch.Attempt,
				WorkerID:              p.opts.WorkerID,
				RequestedDocumentType: dispatch.RequestedDocumentType,
				Status:                "failed",
				ErrorCode:             code,
				ErrorMessage:          err.Error(),
				CompletedAt:           &done,
			}); dbErr != nil {
				return false, fmt.Errorf(
					"persist failed processing run %s (processing error: %v): %w",
					runID, err, dbErr,
				)
			}
		}

		failedPayload := extraction.BuildFailedPayload(
			dispatch.JobID,
			dispatch.DocumentID,
			dispatch.DispatchVersion,
			dispatch.Attempt,
			p.opts.WorkerID,
			runID,
			stage,
			code,
			err.Error(),
			retryable,
		)

		return p.commitResult(ctx, inboxRec, database.OutboxRecord{
			EventID:       fmt.Sprintf("evt-fail-%s", env.EventID),
			EventType:     contracts.EventExtractionFailed,
			SchemaVersion: contracts.SchemaVersionV1,
			AggregateID:   dispatch.DocumentID,
			RoutingKey:    routingKeyForEvent(contracts.EventExtractionFailed, p.opts.ResultRoutingKey),
			Payload:       failedPayload,
		})
	}

	if res == nil {
		return false, fmt.Errorf("pipeline returned nil result for run %s", runID)
	}

	classification := extraction.ClassifyHeuristic(
		res.NormalizedText,
		dispatch.RequestedDocumentType,
	)

	var parsed map[string]any
	var providerName, modelVer, outSHA string
	warnings := append([]string(nil), res.Warnings...)

	if p.llm != nil {
		llmResp, llmErr := p.llm.GenerateStructuredOutput(ctx, llm.StructuredRequest{
			DocumentType:  classification.DocumentType,
			SchemaVersion: classification.SchemaVersion,
			PromptVersion: p.opts.PromptVersion,
			SystemPrompt:  "Extract structured fields as a single valid JSON object.",
			UserPrompt:    res.NormalizedText,
			AllowCloudAI:  p.opts.AllowCloudAI,
		})
		if llmErr != nil {
			warnings = append(warnings, fmt.Sprintf("llm extraction fallback: %v", llmErr))
		} else {
			parsed = llmResp.Parsed
			providerName = llmResp.Provider
			modelVer = llmResp.ModelVersion
			outSHA = llmResp.OutputSHA256
		}
	}

	if modelVer == "" {
		modelVer = p.opts.ModelName
	}

	entities := extraction.ExtractEntityCandidates(parsed)
	relationships := extraction.BuildRelationshipSuggestions(
		classification.DocumentType,
		entities,
	)

	pageCount := 0
	if res.Inspection != nil {
		pageCount = res.Inspection.PageCount
	}

	completedPayload := extraction.BuildCompletedPayload(extraction.CompletedInput{
		JobID:                dispatch.JobID,
		DocumentID:           dispatch.DocumentID,
		DispatchVersion:      dispatch.DispatchVersion,
		Attempt:              dispatch.Attempt,
		WorkerID:             p.opts.WorkerID,
		ProcessingRunID:      runID,
		Classification:       classification,
		Provider:             providerName,
		ModelVersion:         modelVer,
		PromptVersion:        p.opts.PromptVersion,
		OutputSHA256:         outSHA,
		ParsedOutput:         parsed,
		EntitySuggestions:    entities,
		RelationshipSuggests: relationships,
		PageCount:            pageCount,
		OCRPagesAttempted:    len(res.OCRPagesAttempted),
		Warnings:             warnings,
		ConfiguredTrainingOK: p.opts.ConfiguredTrainingOK,
	})

	done := time.Now().UTC()
	if p.runs != nil {
		if err := p.upsertRun(ctx, database.RunRecord{
			ID:                    runID,
			JobID:                 dispatch.JobID,
			DocumentID:            dispatch.DocumentID,
			DispatchVersion:       dispatch.DispatchVersion,
			Attempt:               dispatch.Attempt,
			WorkerID:              p.opts.WorkerID,
			RequestedDocumentType: dispatch.RequestedDocumentType,
			Status:                "completed",
			InputSHA256:           res.DocumentSHA256,
			ResultRef:             outSHA,
			CompletedAt:           &done,
		}); err != nil {
			return false, fmt.Errorf("persist completed processing run %s: %w", runID, err)
		}
	}

	dup, err := p.commitResult(ctx, inboxRec, database.OutboxRecord{
		EventID:       fmt.Sprintf("evt-done-%s", env.EventID),
		EventType:     contracts.EventExtractionCompleted,
		SchemaVersion: contracts.SchemaVersionV1,
		AggregateID:   dispatch.DocumentID,
		RoutingKey:    routingKeyForEvent(contracts.EventExtractionCompleted, p.opts.ResultRoutingKey),
		Payload:       completedPayload,
	})
	if err != nil {
		return false, err
	}

	if p.leases != nil && leaseToken != "" {
		if compErr := p.leases.Complete(ctx, dispatch.JobID, p.opts.WorkerID, leaseToken); compErr != nil && p.logger != nil {
			p.logger.Warn("lease_complete_report_failed", "job_id", dispatch.JobID, "error", compErr)
		}
	}

	return dup, nil
}

func (p *JobProcessor) startHeartbeatLoop(ctx context.Context, jobID, leaseToken string) func() {
	if p.leases == nil || strings.TrimSpace(leaseToken) == "" {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(p.opts.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				hbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := p.leases.Heartbeat(hbCtx, jobID, p.opts.WorkerID, leaseToken)
				cancel()
				if err != nil && p.logger != nil {
					p.logger.Warn("lease_heartbeat_failed", "job_id", jobID, "error", err)
				}
			}
		}
	}()
	return func() { <-done }
}

func (p *JobProcessor) commitResult(
	ctx context.Context,
	inbox database.InboxRecord,
	outbox database.OutboxRecord,
) (bool, error) {
	if p.inboxStore == nil {
		return false, fmt.Errorf("inbox/outbox store is nil")
	}

	dbCtx, cancel := context.WithTimeout(ctx, p.opts.DatabaseTimeout)
	defer cancel()

	started := time.Now()
	if p.logger != nil {
		p.logger.Info("result_commit_started",
			"inbox_event_id", inbox.EventID,
			"outbox_event_id", outbox.EventID,
			"event_type", outbox.EventType,
			"routing_key", outbox.RoutingKey,
		)
	}

	dup, err := p.inboxStore.RecordInboxAndOutbox(dbCtx, inbox, outbox)
	if err != nil {
		if p.logger != nil {
			p.logger.Error("failed to commit inbox/outbox transaction",
				"inbox_event_id", inbox.EventID,
				"outbox_event_id", outbox.EventID,
				"error", err,
			)
		}
		return false, err
	}

	if p.logger != nil {
		p.logger.Info("result_commit_completed",
			"inbox_event_id", inbox.EventID,
			"outbox_event_id", outbox.EventID,
			"duplicate", dup,
			"duration_ms", time.Since(started).Milliseconds(),
		)
	}

	return dup, nil
}

func (p *JobProcessor) upsertRun(ctx context.Context, rec database.RunRecord) error {
	dbCtx, cancel := context.WithTimeout(ctx, p.opts.DatabaseTimeout)
	defer cancel()

	started := time.Now()
	err := p.runs.UpsertRun(dbCtx, rec)

	if p.logger != nil {
		if err != nil {
			p.logger.Error("processing_run_persist_failed",
				"run_id", rec.ID,
				"status", rec.Status,
				"duration_ms", time.Since(started).Milliseconds(),
				"error", err,
			)
		} else {
			p.logger.Info("processing_run_persisted",
				"run_id", rec.ID,
				"status", rec.Status,
				"duration_ms", time.Since(started).Milliseconds(),
			)
		}
	}

	return err
}
