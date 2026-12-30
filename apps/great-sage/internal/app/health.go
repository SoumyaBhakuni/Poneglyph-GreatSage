package app

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type HealthHandler struct {
	pool    *pgxpool.Pool
	version string
}

func NewHealthHandler(pool *pgxpool.Pool, version string) *HealthHandler {
	if version == "" {
		version = "dev"
	}
	return &HealthHandler{pool: pool, version: version}
}

func (h *HealthHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/health", h.handleHealth)
	mux.HandleFunc("/ready", h.handleReady)
}

func (h *HealthHandler) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":  "ok",
		"service": "great-sage",
		"version": h.version,
	})
}

func (h *HealthHandler) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	dbStatus := "ok"
	statusCode := http.StatusOK
	if h.pool == nil {
		dbStatus = "unavailable"
		statusCode = http.StatusServiceUnavailable
	} else if err := h.pool.Ping(ctx); err != nil {
		dbStatus = "error"
		statusCode = http.StatusServiceUnavailable
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":  map[bool]string{true: "ready", false: "not_ready"}[statusCode == http.StatusOK],
		"service": "great-sage",
		"version": h.version,
		"dependencies": map[string]string{
			"postgres": dbStatus,
		},
	})
}
