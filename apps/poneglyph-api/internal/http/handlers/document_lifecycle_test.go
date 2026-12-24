package handlers

import (
	"net/http"
	"strings"
	"testing"
)

func TestQuarantineRejectsInvalidDocumentID(t *testing.T) {
	context, recorder := setupTestContext(http.MethodDelete, "/documents/invalid-id", nil, "")

	handler := &DocumentLifecycleHandler{}
	handler.Quarantine(context)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, recorder.Code)
	}

	if !strings.Contains(recorder.Body.String(), "invalid_document_id") {
		t.Fatalf("unexpected response: %s", recorder.Body.String())
	}
}

func TestRestoreRejectsInvalidDocumentID(t *testing.T) {
	context, recorder := setupTestContext(http.MethodPost, "/documents/invalid-id/restore", nil, "")

	handler := &DocumentLifecycleHandler{}
	handler.Restore(context)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, recorder.Code)
	}

	if !strings.Contains(recorder.Body.String(), "invalid_document_id") {
		t.Fatalf("unexpected response: %s", recorder.Body.String())
	}
}

func TestDocumentGetRejectsInvalidID(t *testing.T) {
	context, recorder := setupTestContext(http.MethodGet, "/documents/invalid-id", nil, "")

	handler := &DocumentHandler{}
	handler.Get(context)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, recorder.Code)
	}

	if !strings.Contains(recorder.Body.String(), "invalid_document_id") {
		t.Fatalf("unexpected response: %s", recorder.Body.String())
	}
}
