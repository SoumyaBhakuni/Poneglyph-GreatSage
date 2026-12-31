package app

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/poneglyph"
)

type LeaseManager struct {
	client         *poneglyph.Client
	workerID       string
	heartbeatEvery time.Duration
	logger         *slog.Logger
}

type JobLease struct {
	JobID    string
	WorkerID string
	Token    string

	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once

	lostMu sync.RWMutex
	lost   error
}

func NewLeaseManager(
	client *poneglyph.Client,
	workerID string,
	heartbeatEvery time.Duration,
	logger *slog.Logger,
) *LeaseManager {
	if heartbeatEvery <= 0 {
		heartbeatEvery = 3 * time.Minute
	}
	return &LeaseManager{
		client:         client,
		workerID:       strings.TrimSpace(workerID),
		heartbeatEvery: heartbeatEvery,
		logger:         logger,
	}
}

func (m *LeaseManager) Acquire(
	ctx context.Context,
	jobID string,
	dispatchVersion int64,
) (*JobLease, context.Context, error) {
	if m.client == nil {
		return nil, nil, fmt.Errorf("Poneglyph client is nil")
	}
	if strings.TrimSpace(jobID) == "" {
		return nil, nil, fmt.Errorf("jobID is required")
	}
	if dispatchVersion <= 0 {
		return nil, nil, fmt.Errorf("dispatchVersion must be positive")
	}

	token, err := m.client.Start(
		ctx,
		jobID,
		m.workerID,
		dispatchVersion,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("acquire Poneglyph job lease: %w", err)
	}

	workCtx, cancel := context.WithCancel(ctx)
	lease := &JobLease{
		JobID:    jobID,
		WorkerID: m.workerID,
		Token:    token,
		cancel:   cancel,
		done:     make(chan struct{}),
	}

	go m.heartbeatLoop(workCtx, lease)

	return lease, poneglyph.WithLease(workCtx, m.workerID, token), nil
}

func (m *LeaseManager) heartbeatLoop(ctx context.Context, lease *JobLease) {
	ticker := time.NewTicker(m.heartbeatEvery)
	defer ticker.Stop()
	defer close(lease.done)

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			heartbeatCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := m.client.Heartbeat(
				heartbeatCtx,
				lease.JobID,
				lease.WorkerID,
				lease.Token,
			)
			cancel()

			if err != nil {
				lease.lostMu.Lock()
				lease.lost = fmt.Errorf("job lease heartbeat failed: %w", err)
				lease.lostMu.Unlock()

				if m.logger != nil {
					m.logger.Error(
						"job_lease_lost",
						"job_id", lease.JobID,
						"worker_id", lease.WorkerID,
						"error", err,
					)
				}

				lease.cancel()
				return
			}

			if m.logger != nil {
				m.logger.Debug(
					"job_lease_renewed",
					"job_id", lease.JobID,
					"worker_id", lease.WorkerID,
				)
			}
		}
	}
}

func (l *JobLease) LostError() error {
	l.lostMu.RLock()
	defer l.lostMu.RUnlock()
	return l.lost
}

func (l *JobLease) StopHeartbeat() error {
	l.once.Do(func() {
		l.cancel()
		<-l.done
	})
	return l.LostError()
}
