package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppName         string
	Environment     string
	WorkerID        string
	LogLevel        string
	ShutdownTimeout time.Duration

	DatabaseURL      string
	DBMaxConns       int32
	DBMinConns       int32
	DBConnectTimeout time.Duration

	RabbitURL            string
	RabbitExchange       string
	RabbitQueue          string
	RabbitRoutingKeys    []string
	RabbitResultKeys     []string
	RabbitPrefetch       int
	RabbitReconnectLimit int

	PoneglyphBaseURL     string
	PoneglyphWorkerToken string
	PoneglyphHTTPTimeout time.Duration
	DownloadTimeout      time.Duration

	MaxConcurrency  int
	MaxJobDuration  time.Duration
	MaxFileSize     int64
	MaxPageCount    int
	TempDir         string
	HeartbeatPeriod time.Duration

	TesseractPath string
	PopplerDir    string
	OCRLanguages  []string
	OCRTimeout    time.Duration

	AIProvider      string
	AIModel         string
	LocalAIEndpoint string
	AITimeout       time.Duration
	AIMaxResponseB  int64

	AllowCloudAI         bool
	EligibleForTraining  bool
	SensitiveDocsEnabled bool
}

func Load() (Config, error) {
	cfg := Config{
		AppName:         envOrDefault("GREAT_SAGE_APP_NAME", "great-sage"),
		Environment:     envOrDefault("GREAT_SAGE_ENV", "development"),
		WorkerID:        envOrDefault("GREAT_SAGE_WORKER_ID", "great-sage-worker-1"),
		LogLevel:        envOrDefault("GREAT_SAGE_LOG_LEVEL", "info"),
		ShutdownTimeout: durationEnv("GREAT_SAGE_SHUTDOWN_TIMEOUT", 20*time.Second),

		DatabaseURL:      strings.TrimSpace(os.Getenv("GREAT_SAGE_DATABASE_URL")),
		DBMaxConns:       int32Env("GREAT_SAGE_DB_MAX_CONNS", 16),
		DBMinConns:       int32Env("GREAT_SAGE_DB_MIN_CONNS", 2),
		DBConnectTimeout: durationEnv("GREAT_SAGE_DB_CONNECT_TIMEOUT", 10*time.Second),

		RabbitURL:            strings.TrimSpace(os.Getenv("RABBITMQ_URL")),
		RabbitExchange:       envOrDefault("RABBITMQ_EXCHANGE", "poneglyph.events"),
		RabbitQueue:          envOrDefault("GREAT_SAGE_QUEUE", "great-sage.jobs.v1"),
		RabbitRoutingKeys:    csvEnv("GREAT_SAGE_ROUTING_KEYS", []string{"processing.job_requested", "processing.job_retry_requested", "processing.job_manual_retry_requested"}),
		RabbitResultKeys:     csvEnv("GREAT_SAGE_RESULT_ROUTING_KEYS", []string{"extraction.completed", "extraction.failed"}),
		RabbitPrefetch:       intEnv("GREAT_SAGE_PREFETCH", 4),
		RabbitReconnectLimit: intEnv("GREAT_SAGE_RECONNECT_LIMIT", 0),

		PoneglyphBaseURL:     strings.TrimSpace(os.Getenv("PONEGLYPH_INTERNAL_BASE_URL")),
		PoneglyphWorkerToken: strings.TrimSpace(os.Getenv("PONEGLYPH_WORKER_TOKEN")),
		PoneglyphHTTPTimeout: durationEnv("PONEGLYPH_HTTP_TIMEOUT", 15*time.Second),
		DownloadTimeout:      durationEnv("GREAT_SAGE_DOWNLOAD_TIMEOUT", 60*time.Second),

		MaxConcurrency:  intEnv("GREAT_SAGE_MAX_CONCURRENCY", 2),
		MaxJobDuration:  durationEnv("GREAT_SAGE_MAX_JOB_DURATION", 15*time.Minute),
		MaxFileSize:     int64Env("GREAT_SAGE_MAX_FILE_SIZE_BYTES", 50*1024*1024),
		MaxPageCount:    intEnv("GREAT_SAGE_MAX_PAGE_COUNT", 500),
		TempDir:         envOrDefault("GREAT_SAGE_TEMP_DIR", "/tmp/great-sage"),
		HeartbeatPeriod: durationEnv("GREAT_SAGE_HEARTBEAT_INTERVAL", 30*time.Second),

		TesseractPath: envOrDefault("TESSERACT_PATH", "tesseract"),
		PopplerDir:    envOrDefault("POPPLER_BIN_DIR", ""),
		OCRLanguages:  csvEnv("OCR_LANGUAGES", []string{"eng"}),
		OCRTimeout:    durationEnv("OCR_TIMEOUT", 10*time.Minute),

		AIProvider:      envOrDefault("GREAT_SAGE_AI_PROVIDER", "local"),
		AIModel:         envOrDefault("GREAT_SAGE_AI_MODEL", "qwen2.5:7b"),
		LocalAIEndpoint: envOrDefault("GREAT_SAGE_LOCAL_AI_ENDPOINT", "http://127.0.0.1:11434/v1"),
		AITimeout:       durationEnv("GREAT_SAGE_AI_TIMEOUT", 120*time.Second),
		AIMaxResponseB:  int64Env("GREAT_SAGE_AI_MAX_RESPONSE_BYTES", 4*1024*1024),

		AllowCloudAI:         boolEnv("GREAT_SAGE_ALLOW_CLOUD_AI", false),
		EligibleForTraining:  false,
		SensitiveDocsEnabled: boolEnv("GREAT_SAGE_SENSITIVE_DOCS_ENABLED", true),
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	var errs []string
	if c.DatabaseURL == "" {
		errs = append(errs, "GREAT_SAGE_DATABASE_URL is required")
	}
	if c.DBMaxConns <= 0 || c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns {
		errs = append(errs, "invalid PostgreSQL pool bounds")
	}
	if c.RabbitURL == "" || c.RabbitExchange == "" || c.RabbitQueue == "" || c.RabbitPrefetch <= 0 {
		errs = append(errs, "invalid RabbitMQ configuration")
	}
	if c.PoneglyphBaseURL == "" {
		errs = append(errs, "PONEGLYPH_INTERNAL_BASE_URL is required")
	}
	if c.MaxConcurrency <= 0 || c.MaxFileSize <= 0 || c.MaxPageCount <= 0 {
		errs = append(errs, "invalid processing limits")
	}
	if c.ShutdownTimeout <= 0 || c.MaxJobDuration <= 0 || c.HeartbeatPeriod <= 0 || c.OCRTimeout <= 0 || c.AITimeout <= 0 {
		errs = append(errs, "invalid timeout values")
	}
	switch c.AIProvider {
	case "local":
		if c.LocalAIEndpoint == "" {
			errs = append(errs, "GREAT_SAGE_LOCAL_AI_ENDPOINT is required for local provider")
		}
	default:
		errs = append(errs, fmt.Sprintf("unsupported AI provider %q (local is required by default)", c.AIProvider))
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func envOrDefault(k, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return fallback
}

func csvEnv(k string, fallback []string) []string {
	raw := strings.TrimSpace(os.Getenv(k))
	if raw == "" {
		return append([]string(nil), fallback...)
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return append([]string(nil), fallback...)
	}
	return out
}

func boolEnv(k string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func intEnv(k string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func int32Env(k string, fallback int32) int32 {
	return int32(intEnv(k, int(fallback)))
}

func int64Env(k string, fallback int64) int64 {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func durationEnv(k string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
