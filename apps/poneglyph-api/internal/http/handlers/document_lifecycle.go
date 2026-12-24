package handlers

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
)

type DocumentLifecycleHandler struct {
	Documents *repository.DocumentRepository
	Audits    *repository.AuditRepository
	Log       *slog.Logger
}

func NewDocumentLifecycleHandler(
	documents *repository.DocumentRepository,
	audits *repository.AuditRepository,
	log *slog.Logger,
) *DocumentLifecycleHandler {
	return &DocumentLifecycleHandler{
		Documents: documents,
		Audits:    audits,
		Log:       log,
	}
}

func (h *DocumentLifecycleHandler) Quarantine(c *gin.Context) {
	id, err := bson.ObjectIDFromHex(c.Param("id"))
	if err != nil {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_document_id",
			"Document ID is invalid",
		)
		return
	}

	ctx, cancel := context.WithTimeout(
		c.Request.Context(),
		10*time.Second,
	)
	defer cancel()

	document, err := h.Documents.FindByIDIncludingQuarantined(ctx, id)
	if err != nil {
		h.Log.Error(
			"Document lookup before quarantine failed",
			slog.String("document_id", id.Hex()),
			slog.String("error", err.Error()),
		)

		respondError(
			c,
			http.StatusInternalServerError,
			"document_lookup_failed",
			"Could not retrieve document",
		)
		return
	}

	if document == nil {
		respondError(
			c,
			http.StatusNotFound,
			"document_not_found",
			"Document was not found",
		)
		return
	}

	// Repeated DELETE requests are safe and predictable.
	if document.DeletionStatus == "quarantined" {
		c.JSON(http.StatusOK, gin.H{
			"id":                   id.Hex(),
			"deletionStatus":       "quarantined",
			"deletedAt":            document.DeletedAt,
			"message":              "Document is already in quarantine",
			"originalFileRetained": true,
		})
		return
	}

	if document.DeletionStatus != "active" {
		respondError(
			c,
			http.StatusConflict,
			"invalid_deletion_state",
			"Document cannot be quarantined from its current state",
		)
		return
	}

	now := time.Now().UTC()
	documentID := id

	audit := &models.AuditLog{
		ID:         bson.NewObjectID(),
		DocumentID: &documentID,
		Action:     "document.quarantined",
		TargetType: "document",
		TargetID:   id.Hex(),
		Details: bson.M{
			"originalFilename":     document.OriginalFile.OriginalFilename,
			"storageKey":           document.OriginalFile.StorageKey,
			"quarantineDays":       30,
			"originalFileRetained": true,
		},
		CreatedAt: now,
	}

	// Document update and audit insertion happen in one transaction.
	updated, err := h.Documents.QuarantineWithAudit(
		ctx,
		h.Audits,
		id,
		audit,
	)
	if err != nil {
		h.Log.Error(
			"Document quarantine transaction failed",
			slog.String("document_id", id.Hex()),
			slog.String("error", err.Error()),
		)

		respondError(
			c,
			http.StatusInternalServerError,
			"quarantine_failed",
			"Could not quarantine document and record its audit event",
		)
		return
	}

	if !updated {
		respondError(
			c,
			http.StatusConflict,
			"document_state_changed",
			"Document state changed during the operation; retrieve it and retry if needed",
		)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"id":                   id.Hex(),
		"deletionStatus":       "quarantined",
		"deletedAt":            now,
		"quarantineDays":       30,
		"originalFileRetained": true,
		"auditRecorded":        true,
		"message":              "Document moved to quarantine successfully",
	})
}

func (h *DocumentLifecycleHandler) Restore(c *gin.Context) {
	id, err := bson.ObjectIDFromHex(c.Param("id"))
	if err != nil {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_document_id",
			"Document ID is invalid",
		)
		return
	}

	ctx, cancel := context.WithTimeout(
		c.Request.Context(),
		10*time.Second,
	)
	defer cancel()

	document, err := h.Documents.FindByIDIncludingQuarantined(ctx, id)
	if err != nil {
		h.Log.Error(
			"Document lookup before restoration failed",
			slog.String("document_id", id.Hex()),
			slog.String("error", err.Error()),
		)

		respondError(
			c,
			http.StatusInternalServerError,
			"document_lookup_failed",
			"Could not retrieve document",
		)
		return
	}

	if document == nil {
		respondError(
			c,
			http.StatusNotFound,
			"document_not_found",
			"Document was not found",
		)
		return
	}

	// Repeated restoration requests are safe and predictable.
	if document.DeletionStatus == "active" {
		c.JSON(http.StatusOK, gin.H{
			"id":             id.Hex(),
			"deletionStatus": "active",
			"message":        "Document is already active",
		})
		return
	}

	if document.DeletionStatus != "quarantined" {
		respondError(
			c,
			http.StatusConflict,
			"invalid_deletion_state",
			"Document cannot be restored from its current state",
		)
		return
	}

	now := time.Now().UTC()
	documentID := id

	audit := &models.AuditLog{
		ID:         bson.NewObjectID(),
		DocumentID: &documentID,
		Action:     "document.restored",
		TargetType: "document",
		TargetID:   id.Hex(),
		Details: bson.M{
			"originalFilename":     document.OriginalFile.OriginalFilename,
			"storageKey":           document.OriginalFile.StorageKey,
			"originalFileRetained": true,
		},
		CreatedAt: now,
	}

	// Document update and audit insertion happen in one transaction.
	updated, err := h.Documents.RestoreWithAudit(
		ctx,
		h.Audits,
		id,
		audit,
	)
	if err != nil {
		h.Log.Error(
			"Document restoration transaction failed",
			slog.String("document_id", id.Hex()),
			slog.String("error", err.Error()),
		)

		respondError(
			c,
			http.StatusInternalServerError,
			"restore_failed",
			"Could not restore document and record its audit event",
		)
		return
	}

	if !updated {
		respondError(
			c,
			http.StatusConflict,
			"document_state_changed",
			"Document state changed during the operation; retrieve it and retry if needed",
		)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"id":                   id.Hex(),
		"deletionStatus":       "active",
		"restoredAt":           now,
		"originalFileRetained": true,
		"auditRecorded":        true,
		"message":              "Document restored successfully",
	})
}
