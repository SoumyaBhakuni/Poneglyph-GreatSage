package config

import (
	"testing"
	"time"
)

func validConfig() Config {
	return Config{
		AppName:              "great-sage",
		Environment:          "test",
		WorkerID:             "worker-1",
		LogLevel:             "info",
		ShutdownTimeout:      5 * time.Second,
		DatabaseURL:          "postgres://user:pass@localhost:5432/great_sage",
		DBMaxConns:           8,
		DBMinConns:           1,
		DBConnectTimeout:     5 * time.Second,
		RabbitURL:            "amqp://poneglyph:secret@localhost:5672/",
		RabbitExchange:       "poneglyph.events",
		RabbitQueue:          "great-sage.jobs.v1",
		RabbitPrefetch:       2,
		PoneglyphBaseURL:     "http://127.0.0.1:8080",
		PoneglyphHTTPTimeout: 5 * time.Second,
		DownloadTimeout:      10 * time.Second,
		MaxConcurrency:       1,
		MaxJobDuration:       time.Minute,
		MaxFileSize:          1024 * 1024,
		MaxPageCount:         10,
		HeartbeatPeriod:      5 * time.Second,
		OCRTimeout:           30 * time.Second,
		AIProvider:           "local",
		LocalAIEndpoint:      "http://127.0.0.1:11434/v1",
		AITimeout:            10 * time.Second,
		EligibleForTraining:  false,
	}
}

func TestConfigValidate(t *testing.T) {
	cfg := validConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got %v", err)
	}
	if cfg.AllowCloudAI || cfg.EligibleForTraining {
		t.Fatalf("expected conservative privacy defaults")
	}

	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"missing db", func(c *Config) { c.DatabaseURL = "" }},
		{"bad rabbit", func(c *Config) { c.RabbitURL = "" }},
		{"missing poneglyph", func(c *Config) { c.PoneglyphBaseURL = "" }},
		{"bad limits", func(c *Config) { c.MaxPageCount = 0 }},
		{"bad timeout", func(c *Config) { c.AITimeout = 0 }},
		{"bad ai provider", func(c *Config) { c.AIProvider = "openai" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig()
			tc.mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}
