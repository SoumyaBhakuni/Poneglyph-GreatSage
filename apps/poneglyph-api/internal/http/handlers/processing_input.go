package handlers

import (
	"log/slog"
	"net/http"
	"strconv"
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
	CurrentJobID     string    `json:"currentJobId"`
	DispatchVersion  int64     `json:"dispatchVersion"`
}

type ProcessingInputHandler struct {
	documents *repository.DocumentRepository
	jobs      *repository.ProcessingJobRepository
	storage   *storage.S3Storage
	cfg       *config.Config
	log       *slog.Logger
}

func NewProcessingInputHandler(
	documents *repository.DocumentRepository,
	jobRepository *repository.ProcessingJobRepository,
	objectStorage *storage.S3Storage,
	cfg *config.Config,
	log *slog.Logger,
) *ProcessingInputHandler {
	return &ProcessingInputHandler{
		documents: documents,
		jobs:      jobRepository,
		storage:   objectStorage,
		cfg:       cfg,
		log:       log,
	}
}

func (h *ProcessingInputHandler) GetProcessingInput(c *gin.Context) {
	rawDocumentID := strings.TrimSpace(c.Param("id"))
	if rawDocumentID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "document id is required",
		})
		return
	}

	documentID, err := bson.ObjectIDFromHex(rawDocumentID)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid document id",
		})
		return
	}

	rawJobID := strings.TrimSpace(c.Query("jobId"))
	if rawJobID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "jobId is required",
		})
		return
	}

	jobID, err := bson.ObjectIDFromHex(rawJobID)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid jobId",
		})
		return
	}

	rawDispatchVersion := strings.TrimSpace(c.Query("dispatchVersion"))
	if rawDispatchVersion == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "dispatchVersion is required",
		})
		return
	}

	dispatchVersion, err := strconv.ParseInt(rawDispatchVersion, 10, 64)
	if err != nil || dispatchVersion <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "dispatchVersion must be a positive integer",
		})
		return
	}

	worker := strings.TrimSpace(c.GetHeader("X-Worker-ID"))
	leaseToken := strings.TrimSpace(c.GetHeader("X-Job-Lease-Token"))
	if worker == "" || leaseToken == "" {
		c.JSON(http.StatusUnauthorized, gin.H{
			"error": "worker identity and job lease token are required",
		})
		return
	}

	job, doc, err := h.jobs.ValidateProcessingInput(
		c.Request.Context(),
		documentID,
		jobID,
		dispatchVersion,
		worker,
		leaseToken,
	)
	if err != nil {
		h.log.Warn(
			"processing input validation rejected",
			"documentId", rawDocumentID,
			"jobId", rawJobID,
			"dispatchVersion", dispatchVersion,
			"worker", worker,
			"error", err,
		)
		c.JSON(http.StatusConflict, gin.H{
			"error": "processing input is no longer available for this job dispatch",
		})
		return
	}

	if strings.EqualFold(strings.TrimSpace(doc.DeletionStatus), "quarantined") {
		c.JSON(http.StatusConflict, gin.H{
			"error": "document is quarantined",
		})
		return
	}

	if strings.TrimSpace(doc.OriginalFile.StorageKey) == "" {
		c.JSON(http.StatusConflict, gin.H{
			"error": "document has no storage key",
		})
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
		h.log.Error(
			"failed to presign document download url",
			"documentId", rawDocumentID,
			"jobId", rawJobID,
			"error", err,
		)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "failed to prepare document download url",
		})
		return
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
		CurrentJobID:     job.ID.Hex(),
		DispatchVersion:  job.DispatchVersion,
	})
}
