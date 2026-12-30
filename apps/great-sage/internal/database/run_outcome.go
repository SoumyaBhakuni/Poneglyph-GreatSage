package database

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type RunOutcome struct {
	Status       string
	ErrorCode    string
	ErrorMessage string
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

	var outcome RunOutcome
	err := s.pool.QueryRow(ctx, `
		SELECT status, error_code, error_message
		FROM processing_runs
		WHERE job_id = $1
		  AND dispatch_version = $2
		  AND attempt = $3
	`, jobID, dispatchVersion, attempt).Scan(
		&outcome.Status,
		&outcome.ErrorCode,
		&outcome.ErrorMessage,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("processing run outcome was not found")
		}
		return nil, fmt.Errorf("load processing run outcome: %w", err)
	}

	return &outcome, nil
}