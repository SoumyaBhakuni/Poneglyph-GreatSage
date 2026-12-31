package logger

import (
	"log/slog"
	"os"
	"strings"
)

func New(environment string) *slog.Logger {
	var handler slog.Handler

	if strings.EqualFold(environment, "production") {
		handler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelInfo,
		})
	} else {
		handler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		})
	}

	return slog.New(handler).With(
		slog.String("service", "poneglyph-api"),
		slog.String("environment", environment),
	)
}
