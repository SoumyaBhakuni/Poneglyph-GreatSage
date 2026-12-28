package handlers

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestKnowledgeHandlerInvalidIDsAndValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewKnowledgeHandler(nil, nil, nil, nil, nil, nil, nil, nil)
	r := gin.New()
	h.RegisterRoutes(r.Group("/api/v1"))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/entities/not-an-id", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid id, got %d", w.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/entities", bytes.NewBufferString(`{}`))
	req.Header.Set("Content-Type", "application/json")
	w = httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when service unavailable, got %d", w.Code)
	}
}
