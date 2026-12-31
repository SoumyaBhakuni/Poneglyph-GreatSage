package database

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type RunRecord struct {
	ID                    string
	JobID                 string
	DocumentID            string
	DispatchVersion       int
	Attempt               int
	WorkerID              string
	RequestedDocumentType string
	Status                string
	InputSHA256           string
	ModelVersionID        *string
	PromptVersionID       *string
	ResultRef             string
	ErrorCode             string
	ErrorMessage          string
	StartedAt             *time.Time
	CompletedAt           *time.Time
}

type StageRunRecord struct {
	ID           string
	RunID        string
	Stage        string
	Status       string
	DurationMS   int64
	ErrorCode    string
	ErrorMessage string
	StartedAt    *time.Time
	CompletedAt  *time.Time
}

type RunStore struct {
	pool *pgxpool.Pool
}

type RunOutcome struct {
	ID           string
	Status       string
	ErrorCode    string
	ErrorMessage string
	ResultRef    string
}

func NewRunStore(pool *pgxpool.Pool) *RunStore {
	return &RunStore{pool: pool}
}

func (s *RunStore) UpsertRun(ctx context.Context, rec RunRecord) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("database pool is nil")
	}
	if strings.TrimSpace(rec.ID) == "" || strings.TrimSpace(rec.JobID) == "" || strings.TrimSpace(rec.DocumentID) == "" {
		return fmt.Errorf("run id, job_id, and document_id are required")
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO processing_runs (
			id, job_id, document_id, dispatch_version, attempt, worker_id,
			requested_document_type, status, input_sha256,
			model_version_id, prompt_version_id, result_ref,
			error_code, error_message, started_at, completed_at,
			created_at, updated_at
		)
		VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9,
			$10, $11, $12,
			$13, $14, $15, $16,
			NOW(), NOW()
		)
		ON CONFLICT (job_id, dispatch_version) DO UPDATE SET
			attempt = EXCLUDED.attempt,
			worker_id = EXCLUDED.worker_id,
			requested_document_type = CASE
				WHEN EXCLUDED.requested_document_type <> '' THEN EXCLUDED.requested_document_type
				ELSE processing_runs.requested_document_type
			END,
			status = EXCLUDED.status,
			input_sha256 = CASE
				WHEN EXCLUDED.input_sha256 <> '' THEN EXCLUDED.input_sha256
				ELSE processing_runs.input_sha256
			END,
			model_version_id = COALESCE(EXCLUDED.model_version_id, processing_runs.model_version_id),
			prompt_version_id = COALESCE(EXCLUDED.prompt_version_id, processing_runs.prompt_version_id),
			result_ref = CASE
				WHEN EXCLUDED.result_ref <> '' THEN EXCLUDED.result_ref
				ELSE processing_runs.result_ref
			END,
			error_code = EXCLUDED.error_code,
			error_message = EXCLUDED.error_message,
			started_at = COALESCE(processing_runs.started_at, EXCLUDED.started_at),
			completed_at = COALESCE(EXCLUDED.completed_at, processing_runs.completed_at),
			updated_at = NOW()
	`,
		rec.ID, rec.JobID, rec.DocumentID, rec.DispatchVersion, rec.Attempt, rec.WorkerID,
		rec.RequestedDocumentType, rec.Status, rec.InputSHA256,
		rec.ModelVersionID, rec.PromptVersionID, rec.ResultRef,
		rec.ErrorCode, rec.ErrorMessage, rec.StartedAt, rec.CompletedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert processing_runs: %w", err)
	}
	return nil
}

func (s *RunStore) UpsertStageRun(ctx context.Context, rec StageRunRecord) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("database pool is nil")
	}
	if strings.TrimSpace(rec.ID) == "" || strings.TrimSpace(rec.RunID) == "" || strings.TrimSpace(rec.Stage) == "" {
		return fmt.Errorf("stage run id, run_id, and stage are required")
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO processing_stage_runs (
			id, run_id, stage, status, duration_ms,
			error_code, error_message, started_at, completed_at, created_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
		ON CONFLICT (run_id, stage) DO UPDATE SET
			status = EXCLUDED.status,
			duration_ms = EXCLUDED.duration_ms,
			error_code = EXCLUDED.error_code,
			error_message = EXCLUDED.error_message,
			started_at = COALESCE(processing_stage_runs.started_at, EXCLUDED.started_at),
			completed_at = COALESCE(EXCLUDED.completed_at, processing_stage_runs.completed_at)
	`,
		rec.ID, rec.RunID, rec.Stage, rec.Status, rec.DurationMS,
		rec.ErrorCode, rec.ErrorMessage, rec.StartedAt, rec.CompletedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert processing_stage_runs: %w", err)
	}
	return nil
}

func (s *RunStore) GetRunOutcome(
	ctx context.Context,
	jobID string,
	dispatchVersion int,
	attempt int,
) (*RunOutcome, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("database pool is nil")
	}
	if strings.TrimSpace(jobID) == "" {
		return nil, fmt.Errorf("job_id is required")
	}

	var out RunOutcome
	err := s.pool.QueryRow(ctx, `
		SELECT id, status, error_code, error_message, result_ref
		FROM processing_runs
		WHERE job_id = $1 AND dispatch_version = $2 AND attempt = $3
	`, jobID, dispatchVersion, attempt).Scan(
		&out.ID,
		&out.Status,
		&out.ErrorCode,
		&out.ErrorMessage,
		&out.ResultRef,
	)
	if err != nil {
		return nil, fmt.Errorf("query processing_runs outcome: %w", err)
	}
	return &out, nil
}
