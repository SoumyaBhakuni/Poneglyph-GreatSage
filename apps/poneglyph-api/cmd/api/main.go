package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"poneglyph-api/internal/config"
	"poneglyph-api/internal/database"
	poneglyphhttp "poneglyph-api/internal/http"
	"poneglyph-api/internal/logger"
	"poneglyph-api/internal/messaging"
	"poneglyph-api/internal/migrations"
	"poneglyph-api/internal/recovery"
	"poneglyph-api/internal/repository"
	"poneglyph-api/internal/storage"
)

func main() {
	if err := run(); err != nil {
		slog.Error(
			"Application stopped with an error",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	log := logger.New(cfg.Environment)

	log.Info(
		"Starting Poneglyph API",
		slog.String("app", cfg.AppName),
		slog.String("environment", cfg.Environment),
	)

	startupCtx, startupCancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer startupCancel()

	db, err := database.Connect(
		startupCtx,
		cfg.MongoURI,
		cfg.MongoDatabase,
		log,
	)
	if err != nil {
		return err
	}

	closeDatabase := func() {
		closeCtx, closeCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer closeCancel()

		if err := db.Close(closeCtx); err != nil {
			log.Error(
				"Failed to close MongoDB connection",
				slog.String("error", err.Error()),
			)
		}
	}

	// Initialize SeaweedFS S3-compatible storage.
	objectStorage, err := storage.NewS3Storage(storage.Config{
		Endpoint:        cfg.S3Endpoint,
		Region:          cfg.S3Region,
		Bucket:          cfg.S3Bucket,
		AccessKeyID:     cfg.S3AccessKeyID,
		SecretAccessKey: cfg.S3SecretAccessKey,
		UsePathStyle:    cfg.S3UsePathStyle,
	})
	if err != nil {
		closeDatabase()
		return err
	}

	storageCtx, storageCancel := context.WithTimeout(
		startupCtx,
		15*time.Second,
	)

	if err := objectStorage.EnsureBucket(storageCtx); err != nil {
		storageCancel()
		closeDatabase()
		return err
	}

	storageCancel()

	log.Info(
		"Object storage connection established",
		slog.String("provider", "seaweedfs"),
		slog.String("bucket", cfg.S3Bucket),
	)

	// Run MongoDB migrations before accepting HTTP requests.
	migrationCtx, migrationCancel := context.WithTimeout(
		startupCtx,
		60*time.Second,
	)

	if err := migrations.Run(
		migrationCtx,
		db.Database,
		log,
	); err != nil {
		migrationCancel()
		closeDatabase()
		return err
	}

	migrationCancel()

	log.Info("Database migrations completed")

	rabbit, err := messaging.Connect(
		cfg.RabbitMQURL,
		cfg.RabbitMQExchange,
		cfg.RabbitMQQueue,
		cfg.RabbitMQRoutingKey,
	)
	if err != nil {
		closeDatabase()
		return err
	}

	defer func() {
		if err := rabbit.Close(); err != nil {
			log.Error(
				"Failed to close RabbitMQ",
				slog.String("error", err.Error()),
			)
		}
	}()

	log.Info(
		"RabbitMQ connection established",
		slog.String("exchange", cfg.RabbitMQExchange),
		slog.String("queue", cfg.RabbitMQQueue),
	)

	serverAddress := cfg.HTTPAddress + ":" + cfg.HTTPPort

	router := poneglyphhttp.NewRouter(
		db,
		objectStorage,
		cfg,
		log,
		cfg.Environment,
	)

	server := &http.Server{
		Addr:              serverAddress,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Info(
			"HTTP server listening",
			slog.String("address", serverAddress),
		)

		if err := server.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			serverErrors <- err
		}
	}()

	signalCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	outboxPublisher := messaging.NewOutboxPublisher(
		db.Database,
		rabbit,
		log,
	)

	go outboxPublisher.Run(signalCtx)

	log.Info("Outbox publisher started")

	processingJobRepository := repository.NewProcessingJobRepository(
		db.Database,
		db.Client,
	)

	leaseRecovery := recovery.NewLeaseRecoveryService(
		processingJobRepository,
		log,
	)

	leaseRecoveryDone := make(chan struct{})

	go func() {
		defer close(leaseRecoveryDone)
		leaseRecovery.Run(signalCtx)
	}()

	select {
	case err := <-serverErrors:
		stop()
		<-leaseRecoveryDone
		shutdown(server, db, cfg.ShutdownTimeout, log)
		return err

	case <-signalCtx.Done():
		log.Info("Shutdown signal received")
	}

	<-leaseRecoveryDone

	return shutdown(server, db, cfg.ShutdownTimeout, log)
}

func shutdown(
	server *http.Server,
	db *database.MongoDB,
	timeout time.Duration,
	log *slog.Logger,
) error {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		timeout,
	)
	defer cancel()

	log.Info("Starting graceful shutdown")

	var shutdownErr error

	if err := server.Shutdown(ctx); err != nil {
		log.Error(
			"HTTP server graceful shutdown failed",
			slog.String("error", err.Error()),
		)
		shutdownErr = err
	}

	if err := db.Close(ctx); err != nil {
		log.Error(
			"MongoDB shutdown failed",
			slog.String("error", err.Error()),
		)

		if shutdownErr == nil {
			shutdownErr = err
		}
	}

	log.Info("Poneglyph API shutdown complete")

	return shutdownErr
}
