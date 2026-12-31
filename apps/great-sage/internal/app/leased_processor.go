package app

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/database"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/poneglyph"
	contracts "github.com/SoumyaBhakuni/poneglyph-great-sage/packages/shared-contracts/generated/go"
)

type LeasedJobProcessor struct {
	processor *JobProcessor
	leases    *LeaseManager
	client    *poneglyph.Client
	runs      *database.RunStore
}

func NewLeasedJobProcessor(
	processor *JobProcessor,
	leases *LeaseManager,
	client *poneglyph.Client,
	runs *database.RunStore,
) *LeasedJobProcessor {
	return &LeasedJobProcessor{
		processor: processor,
		leases:    leases,
		client:    client,
		runs:      runs,
	}
}

func (p *LeasedJobProcessor) HandleEnvelope(
	ctx context.Context,
	raw []byte,
) (bool, error) {
	var envelope contracts.Envelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return false, fmt.Errorf("decode processing envelope: %w", err)
	}

	var dispatch contracts.ProcessingJobDispatchPayload
	payload, err := json.Marshal(envelope.Payload)
	if err != nil {
		return false, fmt.Errorf("encode dispatch payload: %w", err)
	}
	if err := json.Unmarshal(payload, &dispatch); err != nil {
		return false, fmt.Errorf("decode dispatch payload: %w", err)
	}

	if strings.TrimSpace(dispatch.JobID) == "" ||
		strings.TrimSpace(dispatch.DocumentID) == "" ||
		dispatch.DispatchVersion <= 0 {
		return false, fmt.Errorf("dispatch identity is incomplete")
	}

	lease, workCtx, err := p.leases.Acquire(
		ctx,
		dispatch.JobID,
		int64(dispatch.DispatchVersion),
	)
	if err != nil {
		return false, fmt.Errorf("job lease acquisition rejected: %w", err)
	}

	duplicate, processErr := p.processor.HandleEnvelope(workCtx, raw)
	if processErr != nil {
		leaseErr := lease.LostError()
		_ = lease.StopHeartbeat()

		if leaseErr != nil {
			return false, fmt.Errorf("job lease was lost during processing: %w", leaseErr)
		}
		return false, processErr
	}

	if leaseErr := lease.LostError(); leaseErr != nil {
		_ = lease.StopHeartbeat()
		return false, fmt.Errorf("job lease was lost during processing: %w", leaseErr)
	}

	outcomeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	outcome, outcomeErr := p.runs.GetRunOutcome(
		outcomeCtx,
		dispatch.JobID,
		dispatch.DispatchVersion,
		dispatch.Attempt,
	)
	cancel()

	if outcomeErr != nil {
		_ = lease.StopHeartbeat()
		return false, fmt.Errorf("read committed processing outcome: %w", outcomeErr)
	}

	// Keep the heartbeat alive while retrying a transient lifecycle API error.
	// The result event is already durably committed in Great Sage's outbox.
	lifecycleErr := retryLifecycle(ctx, func(callCtx context.Context) error {
		switch outcome.Status {
		case "completed":
			return p.client.Complete(
				callCtx,
				dispatch.JobID,
				lease.WorkerID,
				lease.Token,
			)

		case "failed":
			_, err := p.client.Fail(
				callCtx,
				dispatch.JobID,
				lease.WorkerID,
				lease.Token,
				outcome.ErrorCode,
				outcome.ErrorMessage,
			)
			return err

		default:
			return fmt.Errorf(
				"unsupported persisted processing outcome %q",
				outcome.Status,
			)
		}
	})

	leaseErr := lease.StopHeartbeat()
	if lifecycleErr != nil {
		return false, fmt.Errorf("commit Poneglyph job lifecycle outcome: %w", lifecycleErr)
	}
	if leaseErr != nil {
		return false, fmt.Errorf("job lease was lost before lifecycle commit: %w", leaseErr)
	}

	return duplicate, nil
}

func retryLifecycle(
	ctx context.Context,
	call func(context.Context) error,
) error {
	var lastErr error

	for attempt := 0; attempt < 5; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		err := call(callCtx)
		cancel()

		if err == nil {
			return nil
		}
		lastErr = err

		if ctx.Err() != nil {
			return ctx.Err()
		}

		delay := time.Duration(attempt+1) * time.Second
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	return lastErr
}
