package handlers

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"poneglyph-api/internal/database"
	"poneglyph-api/internal/storage"
)

type HealthHandler struct {
	DB      *database.MongoDB
	Storage *storage.S3Storage
	Log     *slog.Logger
}

func NewHealthHandler(
	db *database.MongoDB,
	objectStorage *storage.S3Storage,
	log *slog.Logger,
) *HealthHandler {
	return &HealthHandler{
		DB:      db,
		Storage: objectStorage,
		Log:     log,
	}
}

func (h *HealthHandler) Live(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "alive",
		"service": "poneglyph-api",
	})
}

func (h *HealthHandler) Ready(c *gin.Context) {
	ctx, cancel := context.WithTimeout(
		c.Request.Context(),
		5*time.Second,
	)
	defer cancel()

	checks := gin.H{}

	if h.DB == nil {
		checks["mongodb"] = "unavailable"
	} else if err := h.DB.Ping(ctx); err != nil {
		checks["mongodb"] = "unavailable"

		h.Log.Error(
			"MongoDB readiness check failed",
			slog.String("error", err.Error()),
		)
	} else {
		checks["mongodb"] = "available"
	}

	if h.Storage == nil {
		checks["objectStorage"] = "unavailable"
	} else if err := h.Storage.Ping(ctx); err != nil {
		checks["objectStorage"] = "unavailable"

		h.Log.Error(
			"Object storage readiness check failed",
			slog.String("error", err.Error()),
		)
	} else {
		checks["objectStorage"] = "available"
	}

	if checks["mongodb"] != "available" ||
		checks["objectStorage"] != "available" {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"status": "not_ready",
			"checks": checks,
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status": "ready",
		"checks": checks,
	})
}
