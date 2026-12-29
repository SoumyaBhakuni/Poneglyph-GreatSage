package handlers

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/config"
	"poneglyph-api/internal/repository"
	"poneglyph-api/internal/storage"
)

type ProcessingInputResponse struct {
	DocumentID       string    `json:"documentId"`
	OriginalFilename string    `json:"originalFilename"`
	ContentType      string    `json:"contentType"`
	FileSize         int64     `json:"fileSize"`
	SHA256           string    `json:"sha256"`
	PageCount        *int      `json:"pageCount,omitempty"`
	DownloadURL      string    `json:"downloadUrl"`
	ExpiresAt        time.Time `json:"expiresAt"`
	CurrentJobID     string    `json:"currentJobId,omitempty"`
}

type ProcessingInputHandler struct {
	documents *repository.DocumentRepository
	storage   *storage.S3Storage
	cfg       *config.Config
	log       *slog.Logger
}

func NewProcessingInputHandler(
	documents *repository.DocumentRepository,
	objectStorage *storage.S3Storage,
	cfg *config.Config,
	log *slog.Logger,
) *ProcessingInputHandler {
	return &ProcessingInputHandler{
		documents: documents,
		storage:   objectStorage,
		cfg:       cfg,
		log:       log,
	}
}

func (h *ProcessingInputHandler) GetProcessingInput(c *gin.Context) {
	rawID := strings.TrimSpace(c.Param("id"))
	if rawID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "document id is required"})
		return
	}

	oid, err := bson.ObjectIDFromHex(rawID)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid document id"})
		return
	}

	doc, err := h.documents.FindByIDIncludingQuarantined(c.Request.Context(), oid)
	if err != nil {
		h.log.Error("failed to load document for processing input", "documentId", rawID, "error", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load document"})
		return
	}
	if doc == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "document not found"})
		return
	}

	if strings.EqualFold(strings.TrimSpace(doc.DeletionStatus), "quarantined") {
		c.JSON(http.StatusConflict, gin.H{"error": "document is quarantined"})
		return
	}

	if requestedJobID := strings.TrimSpace(c.Query("jobId")); requestedJobID != "" {
		reqJobOID, parseErr := bson.ObjectIDFromHex(requestedJobID)
		if parseErr != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid jobId"})
			return
		}
		if doc.CurrentJobID != nil && !doc.CurrentJobID.IsZero() && *doc.CurrentJobID != reqJobOID {
			c.JSON(http.StatusConflict, gin.H{"error": "requested job is no longer current for document"})
			return
		}
	}

	if strings.TrimSpace(doc.OriginalFile.StorageKey) == "" {
		c.JSON(http.StatusConflict, gin.H{"error": "document has no storage key"})
		return
	}

	ttl := h.cfg.ProcessingInputURLTTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}

	downloadURL, expiresAt, err := h.storage.PresignGetObject(
		c.Request.Context(),
		doc.OriginalFile.StorageKey,
		ttl,
	)
	if err != nil {
		h.log.Error("failed to presign document download url", "documentId", rawID, "error", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to prepare document download url"})
		return
	}

	var currentJobID string
	if doc.CurrentJobID != nil && !doc.CurrentJobID.IsZero() {
		currentJobID = doc.CurrentJobID.Hex()
	}

	c.JSON(http.StatusOK, ProcessingInputResponse{
		DocumentID:       doc.ID.Hex(),
		OriginalFilename: doc.OriginalFile.OriginalFilename,
		ContentType:      doc.OriginalFile.ContentType,
		FileSize:         doc.OriginalFile.SizeBytes,
		SHA256:           doc.OriginalFile.SHA256,
		PageCount:        doc.OriginalFile.PageCount,
		DownloadURL:      downloadURL,
		ExpiresAt:        expiresAt,
		CurrentJobID:     currentJobID,
	})
}
