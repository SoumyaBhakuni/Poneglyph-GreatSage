package recovery

import (
	"context"
	"log/slog"
	"time"

	"poneglyph-api/internal/repository"
)

type LeaseRecoveryService struct {
	repository *repository.ProcessingJobRepository
	logger     *slog.Logger
	interval   time.Duration
	batchSize  int64
}

func NewLeaseRecoveryService(
	repo *repository.ProcessingJobRepository,
	logger *slog.Logger,
) *LeaseRecoveryService {
	return &LeaseRecoveryService{
		repository: repo,
		logger:     logger,
		interval:   15 * time.Second,
		batchSize:  50,
	}
}

func (s *LeaseRecoveryService) Run(ctx context.Context) {
	s.logger.Info("Lease recovery service started")

	// Recover expired jobs immediately at startup.
	s.recover(ctx)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Lease recovery service stopped")
			return

		case <-ticker.C:
			s.recover(ctx)
		}
	}
}

func (s *LeaseRecoveryService) recover(ctx context.Context) {
	recovered, err := s.repository.RecoverExpiredLeases(
		ctx,
		s.batchSize,
	)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error(
				"Failed to recover expired processing leases",
				slog.String("error", err.Error()),
			)
		}
		return
	}

	if recovered > 0 {
		s.logger.Info(
			"Expired processing leases recovered",
			slog.Int64("count", recovered),
		)
	}
}
