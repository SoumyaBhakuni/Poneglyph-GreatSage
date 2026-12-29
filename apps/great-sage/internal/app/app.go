package app

import (
	"context"
	"log/slog"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/config"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/database"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

type App struct {
	cfg    config.Config
	logger *slog.Logger
	db     *pgxpool.Pool
}

func New(ctx context.Context, cfg config.Config, logger *slog.Logger) (*App, error) {
	pool, err := database.Connect(ctx, database.PoolOptions{
		URL:            cfg.DatabaseURL,
		MaxConns:       cfg.DBMaxConns,
		MinConns:       cfg.DBMinConns,
		ConnectTimeout: cfg.DBConnectTimeout,
	})
	if err != nil {
		return nil, err
	}
	if err := migrations.NewRunner(pool).Up(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &App{cfg: cfg, logger: logger, db: pool}, nil
}

func (a *App) Run(ctx context.Context) error {
	a.logger.Info("great sage started",
		"worker_id", a.cfg.WorkerID,
		"env", a.cfg.Environment,
		"ai_provider", a.cfg.AIProvider,
		"allow_cloud_ai", a.cfg.AllowCloudAI,
		"eligible_for_training", a.cfg.EligibleForTraining,
	)
	<-ctx.Done()
	return nil
}

func (a *App) Close() error {
	if a.db != nil {
		a.db.Close()
	}
	if a.logger != nil {
		a.logger.Info("great sage stopped", "worker_id", a.cfg.WorkerID)
	}
	return nil
}
