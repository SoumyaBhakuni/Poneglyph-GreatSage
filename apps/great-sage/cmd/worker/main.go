package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/app"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/config"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/database"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/llm"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/poneglyph"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/processing"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	pool, err := database.Connect(ctx, database.PoolOptions{
		URL:            cfg.DatabaseURL,
		MaxConns:       cfg.DBMaxConns,
		MinConns:       cfg.DBMinConns,
		ConnectTimeout: cfg.DBConnectTimeout,
	})
	if err != nil {
		logger.Error("failed to connect postgres pool", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	runStore := database.NewRunStore(pool)
	inboxOutboxStore := database.NewInboxOutboxStore(pool)

	healthAddr := envOrDefault("GREAT_SAGE_HEALTH_ADDR", ":8081")
	healthHandler := app.NewHealthHandler(pool, envOrDefault("GREAT_SAGE_VERSION", "dev"))
	mux := http.NewServeMux()
	healthHandler.Register(mux)

	httpServer := &http.Server{
		Addr:              healthAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("starting health server", "addr", healthAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("health server error", "error", err)
			stop()
		}
	}()

	resultRoutingKeys := cfg.RabbitResultKeys
	if len(resultRoutingKeys) == 0 {
		resultRoutingKeys = []string{"extraction.completed", "extraction.failed"}
	}

	transport, err := app.DialRabbitMQ(ctx, app.RabbitMQConfig{
		URL:               cfg.RabbitURL,
		EventsExchange:    cfg.RabbitExchange,
		DLXExchange:       envOrDefault("GREAT_SAGE_DLX_EXCHANGE", "poneglyph.dlx"),
		RetryExchange:     envOrDefault("GREAT_SAGE_RETRY_EXCHANGE", "poneglyph.retry"),
		JobsQueue:         cfg.RabbitQueue,
		ResultRoutingKey:  resultRoutingKeys[0],
		ResultRoutingKeys: resultRoutingKeys,
		Prefetch:          cfg.RabbitPrefetch,
		JobTimeout:        envDurationOrDefault("GREAT_SAGE_JOB_TIMEOUT", 30*time.Minute),
		ConfirmTimeout:    envDurationOrDefault("GREAT_SAGE_CONFIRM_TIMEOUT", 5*time.Second),
		Logger:            logger,
	})
	if err != nil {
		logger.Error("failed to connect rabbitmq", "error", err)
		os.Exit(1)
	}
	defer func() { _ = transport.Close() }()
	logger.Info("rabbitmq_connected", "queue", cfg.RabbitQueue, "prefetch", cfg.RabbitPrefetch)

	poneglyphClient := poneglyph.NewClient(
		cfg.PoneglyphBaseURL,
		cfg.PoneglyphWorkerToken,
		cfg.PoneglyphHTTPTimeout,
	)
	workerID := workerIDOrHost(cfg.WorkerID)
	maxFileSize := envInt64OrDefault("GREAT_SAGE_MAX_FILE_SIZE_BYTES", 50*1024*1024)
	maxPageCount := envIntOrDefault("GREAT_SAGE_MAX_PAGE_COUNT", 500)
	tempRoot := envOrDefault("GREAT_SAGE_TEMP_ROOT", filepath.Join(os.TempDir(), "great-sage"))
	if maxFileSize <= 0 || maxPageCount <= 0 {
		logger.Error("invalid PDF processing limits", "max_file_size_bytes", maxFileSize, "max_page_count", maxPageCount)
		os.Exit(1)
	}
	if err := os.MkdirAll(tempRoot, 0o700); err != nil {
		logger.Error("failed to create processing temp directory", "path", tempRoot, "error", err)
		os.Exit(1)
	}
	pipeline := processing.NewPipeline(processing.Options{
		WorkerID:      workerID,
		TempRoot:      tempRoot,
		MaxFileSize:   maxFileSize,
		MaxPageCount:  maxPageCount,
		MinCharsPage:  envIntOrDefault("GREAT_SAGE_MIN_CHARS_PER_PAGE", 24),
		PopplerDir:    os.Getenv("GREAT_SAGE_POPPLER_DIR"),
		TesseractPath: envOrDefault("GREAT_SAGE_TESSERACT_PATH", "tesseract"),
		OCRLanguages:  splitCSV(envOrDefault("GREAT_SAGE_OCR_LANGUAGES", "eng")),
		InspectTime:   envDurationOrDefault("GREAT_SAGE_INSPECT_TIMEOUT", 30*time.Second),
		ExtractTime:   envDurationOrDefault("GREAT_SAGE_EXTRACT_TIMEOUT", 60*time.Second),
		OCRPageTime:   envDurationOrDefault("GREAT_SAGE_OCR_PAGE_TIMEOUT", 15*time.Second),
		DownloadTime:  envDurationOrDefault("GREAT_SAGE_DOWNLOAD_TIMEOUT", 60*time.Second),
		Logger:        logger,
	}, poneglyphClient)

	provider := llm.NewLocalClient(
		cfg.LocalAIEndpoint,
		cfg.AIModel,
		cfg.AITimeout,
		cfg.AIMaxResponseB,
	)

	leaseInterval := envDurationOrDefault(
		"GREAT_SAGE_HEARTBEAT_INTERVAL",
		3*time.Minute,
	)

	processor := app.NewJobProcessor(
		app.JobProcessorOptions{
			WorkerID:             workerID,
			ModelName:            cfg.AIModel,
			PromptVersion:        envOrDefault("GREAT_SAGE_PROMPT_VERSION", "v1"),
			ResultRoutingKey:     envOrDefault("GREAT_SAGE_RESULT_ROUTING_KEY", "extraction.completed"),
			ConfiguredTrainingOK: cfg.EligibleForTraining,
			AllowCloudAI:         cfg.AllowCloudAI,
			DatabaseTimeout:      envDurationOrDefault("GREAT_SAGE_DB_OPERATION_TIMEOUT", 10*time.Second),
			HeartbeatInterval:    leaseInterval,
		},
		pipeline,
		provider,
		runStore,
		inboxOutboxStore,
		logger,
	)

	leaseManager := app.NewLeaseManager(
		poneglyphClient,
		workerID,
		leaseInterval,
		logger,
	)

	leasedProcessor := app.NewLeasedJobProcessor(
		processor,
		leaseManager,
		poneglyphClient,
		runStore,
	)

	relayInterval := time.Duration(envIntOrDefault("GREAT_SAGE_RELAY_INTERVAL_MS", 2000)) * time.Millisecond
	relayBatch := envIntOrDefault("GREAT_SAGE_RELAY_BATCH_SIZE", 25)

	errCh := make(chan error, 2)
	var workers sync.WaitGroup

	relay := app.NewOutboxRelay(inboxOutboxStore, transport, logger, relayInterval, relayBatch)
	workers.Add(1)
	go func() {
		defer workers.Done()
		logger.Info("outbox_relay_started", "interval", relayInterval, "batch_size", relayBatch)
		errCh <- relay.Run(ctx)
	}()

	consumerTag := fmt.Sprintf("%s-consumer", workerID)
	workers.Add(1)
	go func() {
		defer workers.Done()
		logger.Info("job_consumer_started", "consumer_tag", consumerTag, "queue", cfg.RabbitQueue)
		errCh <- transport.ConsumeJobs(ctx, consumerTag, func(jobCtx context.Context, body []byte) error {
			dup, procErr := leasedProcessor.HandleEnvelope(jobCtx, body)
			if procErr != nil {
				return procErr
			}
			if dup {
				logger.Info("duplicate job event handled idempotently")
			}
			return nil
		})
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down worker")
	case runErr := <-errCh:
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			logger.Error("worker loop exited with error", "error", runErr)
		}
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	workersDone := make(chan struct{})
	go func() {
		workers.Wait()
		close(workersDone)
	}()
	select {
	case <-workersDone:
		logger.Info("background_workers_stopped")
	case <-shutdownCtx.Done():
		logger.Warn("background_workers_shutdown_timeout", "error", shutdownCtx.Err())
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func workerIDOrHost(configured string) string {
	if configured = strings.TrimSpace(configured); configured != "" {
		return configured
	}
	return hostnameOrDefault("great-sage-worker")
}

func hostnameOrDefault(fallback string) string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return fallback
	}
	return h
}

func envInt64OrDefault(key string, fallback int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
