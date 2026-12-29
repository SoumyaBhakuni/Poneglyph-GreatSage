package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppName     string
	Environment string
	HTTPAddress string
	HTTPPort    string

	MongoURI      string
	MongoDatabase string

	S3Endpoint        string
	S3Region          string
	S3Bucket          string
	S3AccessKeyID     string
	S3SecretAccessKey string
	S3UsePathStyle    bool

	MaxFileSizeMB      int
	MaxFileSizeMBLimit int
	MaxPages           int
	MaxPagesLimit      int

	ShutdownTimeout time.Duration

	RabbitMQURL        string
	RabbitMQExchange   string
	RabbitMQQueue      string
	RabbitMQRoutingKey string

	WorkerAuthToken       string
	ProcessingInputURLTTL time.Duration
}

func Load() (*Config, error) {
	cfg := &Config{
		AppName:            getEnv("APP_NAME", "poneglyph-api"),
		Environment:        getEnv("APP_ENV", "development"),
		HTTPAddress:        getEnv("HTTP_ADDRESS", "127.0.0.1"),
		HTTPPort:           getEnv("HTTP_PORT", "8080"),
		MongoDatabase:      getEnv("MONGO_DATABASE", "poneglyph"),
		S3Endpoint:         getEnv("S3_ENDPOINT", "http://127.0.0.1:8333"),
		S3Region:           getEnv("S3_REGION", "us-east-1"),
		S3Bucket:           getEnv("S3_BUCKET", "poneglyph-documents"),
		S3AccessKeyID:      getEnv("S3_ACCESS_KEY_ID", ""),
		S3UsePathStyle:     getEnvBool("S3_USE_PATH_STYLE", true),
		ShutdownTimeout:    15 * time.Second,
		RabbitMQURL:        getEnv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"),
		RabbitMQExchange:   getEnv("RABBITMQ_EXCHANGE", "poneglyph.events"),
		RabbitMQQueue:      getEnv("RABBITMQ_QUEUE", "great-sage.jobs.v1"),
		RabbitMQRoutingKey: getEnv("RABBITMQ_ROUTING_KEY", "processing.job_requested"),
		WorkerAuthToken:    strings.TrimSpace(os.Getenv("PONEGLYPH_WORKER_TOKEN")),
	}

	var err error

	cfg.MongoURI, err = buildMongoURI()
	if err != nil {
		return nil, err
	}

	cfg.S3SecretAccessKey = os.Getenv("S3_SECRET_ACCESS_KEY")

	if cfg.S3AccessKeyID == "" || cfg.S3SecretAccessKey == "" {
		return nil, fmt.Errorf(
			"S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are required",
		)
	}

	if _, err := url.ParseRequestURI(cfg.S3Endpoint); err != nil {
		return nil, fmt.Errorf("invalid S3_ENDPOINT: %w", err)
	}

	if cfg.S3Bucket == "" {
		return nil, fmt.Errorf("S3_BUCKET cannot be empty")
	}

	cfg.MaxFileSizeMB, err = getEnvInt("MAX_FILE_SIZE_MB", 50)
	if err != nil {
		return nil, err
	}

	cfg.MaxFileSizeMBLimit, err = getEnvInt("MAX_FILE_SIZE_MB_LIMIT", 100)
	if err != nil {
		return nil, err
	}

	cfg.MaxPages, err = getEnvInt("MAX_PAGES", 500)
	if err != nil {
		return nil, err
	}

	cfg.MaxPagesLimit, err = getEnvInt("MAX_PAGES_LIMIT", 500)
	if err != nil {
		return nil, err
	}

	if cfg.MaxFileSizeMB < 1 ||
		cfg.MaxFileSizeMB > cfg.MaxFileSizeMBLimit {
		return nil, fmt.Errorf(
			"MAX_FILE_SIZE_MB must be between 1 and MAX_FILE_SIZE_MB_LIMIT",
		)
	}

	if cfg.MaxPages < 1 || cfg.MaxPages > cfg.MaxPagesLimit {
		return nil, fmt.Errorf(
			"MAX_PAGES must be between 1 and MAX_PAGES_LIMIT",
		)
	}

	if cfg.MaxFileSizeMBLimit > 100 {
		return nil, fmt.Errorf(
			"MAX_FILE_SIZE_MB_LIMIT cannot exceed the hard limit of 100 MB",
		)
	}

	if cfg.MaxPagesLimit > 500 {
		return nil, fmt.Errorf(
			"MAX_PAGES_LIMIT cannot exceed the hard limit of 500 pages",
		)
	}

	shutdownSeconds, err := getEnvInt(
		"HTTP_SHUTDOWN_TIMEOUT_SECONDS",
		15,
	)
	if err != nil || shutdownSeconds < 1 {
		return nil, fmt.Errorf(
			"HTTP_SHUTDOWN_TIMEOUT_SECONDS must be a positive integer",
		)
	}

	cfg.ShutdownTimeout = time.Duration(shutdownSeconds) * time.Second

	ttlSeconds, err := getEnvInt("PROCESSING_INPUT_URL_TTL_SECONDS", 300)
	if err != nil || ttlSeconds < 30 || ttlSeconds > 3600 {
		return nil, fmt.Errorf(
			"PROCESSING_INPUT_URL_TTL_SECONDS must be between 30 and 3600",
		)
	}
	cfg.ProcessingInputURLTTL = time.Duration(ttlSeconds) * time.Second

	if strings.TrimSpace(cfg.HTTPPort) == "" {
		return nil, fmt.Errorf("HTTP_PORT cannot be empty")
	}

	if strings.TrimSpace(cfg.MongoDatabase) == "" {
		return nil, fmt.Errorf("MONGO_DATABASE cannot be empty")
	}

	if cfg.RabbitMQURL == "" ||
		cfg.RabbitMQExchange == "" ||
		cfg.RabbitMQQueue == "" ||
		cfg.RabbitMQRoutingKey == "" {
		return nil, fmt.Errorf("RabbitMQ configuration is incomplete")
	}

	return cfg, nil
}

func buildMongoURI() (string, error) {
	if uri := strings.TrimSpace(os.Getenv("MONGO_URI")); uri != "" {
		return uri, nil
	}

	username := os.Getenv("MONGO_ROOT_USERNAME")
	password := os.Getenv("MONGO_ROOT_PASSWORD")

	if username == "" || password == "" {
		return "", fmt.Errorf(
			"set MONGO_URI or both MONGO_ROOT_USERNAME and MONGO_ROOT_PASSWORD",
		)
	}

	host := getEnv("MONGO_HOST", "127.0.0.1")
	port := getEnv("MONGO_PORT", "27017")

	credentials := url.UserPassword(username, password).String()

	return fmt.Sprintf(
		"mongodb://%s@%s:%s/?authSource=admin&replicaSet=rs0",
		credentials,
		host,
		port,
	), nil
}

func getEnv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}

	return value
}

func getEnvInt(key string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", key)
	}

	return parsed, nil
}

func getEnvBool(key string, fallback bool) bool {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}

	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}

	return parsed
}
