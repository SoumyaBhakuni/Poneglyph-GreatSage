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
}

type JobProcessor struct {
	opts       JobProcessorOptions
	pipeline   *processing.Pipeline
	llm        llm.LLMProvider
	runs       *database.RunStore
	inboxStore *database.InboxOutboxStore
	logger     *slog.Logger
}

func NewJobProcessor(
	opts JobProcessorOptions,
	pipeline *processing.Pipeline,
	provider llm.LLMProvider,
	runs *database.RunStore,
	inboxStore *database.InboxOutboxStore,
	logger *slog.Logger,
) *JobProcessor {
	if strings.TrimSpace(opts.PromptVersion) == "" {
		opts.PromptVersion = "v1"
	}
	if strings.TrimSpace(opts.ResultRoutingKey) == "" {
		opts.ResultRoutingKey = "poneglyph.results.v1"
	}
	if opts.DatabaseTimeout <= 0 {
		opts.DatabaseTimeout = 10 * time.Second
	}
	return &JobProcessor{
		opts:       opts,
		pipeline:   pipeline,
		llm:        provider,
		runs:       runs,
		inboxStore: inboxStore,
		logger:     logger,
	}
}

func (p *JobProcessor) HandleEnvelope(ctx context.Context, raw []byte) (alreadyProcessed bool, err error) {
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

	res, err := p.pipeline.Run(ctx, runID, processing.JobRequest{
		EventType:             env.EventType,
		JobID:                 dispatch.JobID,
		DocumentID:            dispatch.DocumentID,
		DispatchVersion:       int64(dispatch.DispatchVersion),
		Attempt:               dispatch.Attempt,
		RequestedDocumentType: dispatch.RequestedDocumentType,
		CorrelationID:         env.CorrelationID,
	})

	if p.logger != nil {
		if err != nil {
			p.logger.Error("pipeline_failed",
				"job_id", dispatch.JobID,
				"run_id", runID,
				"duration_ms", time.Since(pipelineStarted).Milliseconds(),
				"error", err,
			)
		} else {
			p.logger.Info("pipeline_completed",
				"job_id", dispatch.JobID,
				"run_id", runID,
				"duration_ms", time.Since(pipelineStarted).Milliseconds(),
				"page_count", len(res.Pages),
				"ocr_pages", len(res.OCRPagesAttempted),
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
			RoutingKey:    p.opts.ResultRoutingKey,
			Payload:       failedPayload,
		})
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

	return p.commitResult(ctx, inboxRec, database.OutboxRecord{
		EventID:       fmt.Sprintf("evt-done-%s", env.EventID),
		EventType:     contracts.EventExtractionCompleted,
		SchemaVersion: contracts.SchemaVersionV1,
		AggregateID:   dispatch.DocumentID,
		RoutingKey:    p.opts.ResultRoutingKey,
		Payload:       completedPayload,
	})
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
