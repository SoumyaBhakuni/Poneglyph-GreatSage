package handlers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pdfcpu/pdfcpu/pkg/api"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/config"
	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
	"poneglyph-api/internal/storage"
)

type DocumentHandler struct {
	Documents *repository.DocumentRepository
	Audits    *repository.AuditRepository
	Jobs      *repository.ProcessingJobRepository
	Storage   *storage.S3Storage
	Config    *config.Config
	Log       *slog.Logger
}

func NewDocumentHandler(
	documents *repository.DocumentRepository,
	audits *repository.AuditRepository,
	jobRepository *repository.ProcessingJobRepository,
	objectStorage *storage.S3Storage,
	cfg *config.Config,
	log *slog.Logger,
) *DocumentHandler {
	return &DocumentHandler{
		Documents: documents,
		Audits:    audits,
		Jobs:      jobRepository,
		Storage:   objectStorage,
		Config:    cfg,
		Log:       log,
	}
}

type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func respondError(c *gin.Context, status int, code, message string) {
	c.JSON(status, gin.H{
		"error": APIError{
			Code:    code,
			Message: message,
		},
	})
}

func validDocumentType(value string) bool {
	switch value {
	case "agreement", "bill", "identification_document":
		return true
	default:
		return false
	}
}

func (h *DocumentHandler) Upload(c *gin.Context) {
	maxBytes := int64(h.Config.MaxFileSizeMB) * 1024 * 1024

	// Allow a small amount of additional space for multipart boundaries
	// and form fields.
	c.Request.Body = http.MaxBytesReader(
		c.Writer,
		c.Request.Body,
		maxBytes+(1*1024*1024),
	)

	documentType := strings.TrimSpace(c.PostForm("documentType"))

	if !validDocumentType(documentType) {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_document_type",
			"documentType must be agreement, bill, or identification_document",
		)
		return
	}

	fileHeader, err := c.FormFile("file")
	if err != nil {
		respondError(
			c,
			http.StatusBadRequest,
			"file_required",
			"Upload a PDF using the multipart field named file",
		)
		return
	}

	if fileHeader.Size <= 0 {
		respondError(
			c,
			http.StatusBadRequest,
			"empty_file",
			"The uploaded file is empty",
		)
		return
	}

	if fileHeader.Size > maxBytes {
		respondError(
			c,
			http.StatusRequestEntityTooLarge,
			"file_too_large",
			fmt.Sprintf("Maximum file size is %d MB", h.Config.MaxFileSizeMB),
		)
		return
	}

	filename := filepath.Base(fileHeader.Filename)
	if filename == "." || filename == string(filepath.Separator) || filename == "" {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_filename",
			"The uploaded filename is invalid",
		)
		return
	}

	if !strings.EqualFold(filepath.Ext(filename), ".pdf") {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_file_extension",
			"Only PDF files are accepted",
		)
		return
	}

	file, err := fileHeader.Open()
	if err != nil {
		respondError(
			c,
			http.StatusBadRequest,
			"file_read_failed",
			"Could not read the uploaded file",
		)
		return
	}
	defer file.Close()

	// Read no more than the configured limit plus one byte.
	fileBytes, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		respondError(
			c,
			http.StatusBadRequest,
			"file_read_failed",
			"Could not read the uploaded file",
		)
		return
	}

	if int64(len(fileBytes)) > maxBytes {
		respondError(
			c,
			http.StatusRequestEntityTooLarge,
			"file_too_large",
			fmt.Sprintf("Maximum file size is %d MB", h.Config.MaxFileSizeMB),
		)
		return
	}

	if len(fileBytes) < 5 || !bytes.HasPrefix(fileBytes, []byte("%PDF-")) {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_pdf",
			"The uploaded file does not have a valid PDF header",
		)
		return
	}

	// Inspect the PDF and enforce the configured page limit.
	pageCount, err := api.PageCount(
		c.Request.Context(),
		bytes.NewReader(fileBytes),
		nil,
	)
	if err != nil {
		h.Log.Warn(
			"PDF parsing failed",
			slog.String("filename", filename),
			slog.String("error", err.Error()),
		)

		respondError(
			c,
			http.StatusBadRequest,
			"pdf_parse_failed",
			"The PDF could not be parsed. It may be damaged, encrypted, or invalid",
		)
		return
	}

	if pageCount < 1 {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_page_count",
			"The PDF does not contain any readable pages",
		)
		return
	}

	if pageCount > h.Config.MaxPages {
		respondError(
			c,
			http.StatusBadRequest,
			"too_many_pages",
			fmt.Sprintf(
				"Maximum allowed page count is %d",
				h.Config.MaxPages,
			),
		)
		return
	}

	// Calculate the SHA-256 checksum of the original bytes.
	hash := sha256.Sum256(fileBytes)
	checksum := hex.EncodeToString(hash[:])

	ctx, cancel := context.WithTimeout(
		c.Request.Context(),
		60*time.Second,
	)
	defer cancel()

	// Find matching active documents. Duplicates are allowed with a warning.
	existingDocuments, err := h.Documents.FindBySHA256(ctx, checksum)
	if err != nil {
		h.Log.Error(
			"Duplicate document lookup failed",
			slog.String("error", err.Error()),
		)

		respondError(
			c,
			http.StatusInternalServerError,
			"document_lookup_failed",
			"Could not check for duplicate documents",
		)
		return
	}

	duplicateIDs := make([]string, 0, len(existingDocuments))
	for _, existing := range existingDocuments {
		duplicateIDs = append(duplicateIDs, existing.ID.Hex())
	}

	documentID := bson.NewObjectID()
	now := time.Now().UTC()

	// Never use the original filename as the storage key.
	storageKey := fmt.Sprintf(
		"originals/%s/%s.pdf",
		now.Format("2006/01"),
		documentID.Hex(),
	)

	// Store the exact original PDF.
	if err := h.Storage.PutObject(
		ctx,
		storageKey,
		"application/pdf",
		bytes.NewReader(fileBytes),
		int64(len(fileBytes)),
	); err != nil {
		h.Log.Error(
			"Original PDF upload failed",
			slog.String("document_id", documentID.Hex()),
			slog.String("error", err.Error()),
		)

		respondError(
			c,
			http.StatusBadGateway,
			"storage_upload_failed",
			"Could not store the original PDF",
		)
		return
	}

	document := &models.Document{
		ID: documentID,
		OriginalFile: models.OriginalFile{
			OriginalFilename: filename,
			StorageProvider:  "seaweedfs",
			StorageKey:       storageKey,
			ContentType:      "application/pdf",
			SizeBytes:        int64(len(fileBytes)),
			SHA256:           checksum,
			PageCount:        &pageCount,
		},
		DocumentType: documentType,
		Processing: models.ProcessingState{
			Status: "queued",
		},
		Verification: models.VerificationState{
			Status:               "not_reviewed",
			HasPendingExtraction: false,
		},
		DeletionStatus: "active",
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	jobID := bson.NewObjectID()
	document.CurrentJobID = &jobID

	job := &models.ProcessingJob{
		ID:                    jobID,
		DocumentID:            documentID,
		Status:                "queued",
		Attempt:               0,
		MaxAttempts:           4,
		RequestedDocumentType: documentType,
		AttemptHistory:        []models.JobAttempt{},
		CancelRequested:       false,
		DispatchVersion:       0,
		CreatedAt:             now,
		UpdatedAt:             now,
	}

	documentIDPointer := documentID

	audit := &models.AuditLog{
		ID:         bson.NewObjectID(),
		DocumentID: &documentIDPointer,
		Action:     "document.uploaded",
		TargetType: "document",
		TargetID:   documentID.Hex(),
		Details: bson.M{
			"documentType": documentType,
			"filename":     filename,
			"sizeBytes":    len(fileBytes),
			"sha256":       checksum,
			"pageCount":    pageCount,
		},
		CreatedAt: now,
	}

	if err := h.Jobs.CreateInitialWithDocument(
		ctx,
		document,
		job,
		audit,
	); err != nil {
		h.Log.Error(
			"Document, initial job, and audit transaction failed",
			slog.String("document_id", documentID.Hex()),
			slog.String("job_id", jobID.Hex()),
			slog.String("error", err.Error()),
		)

		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			10*time.Second,
		)

		if cleanupErr := h.Storage.DeleteObject(cleanupCtx, storageKey); cleanupErr != nil {
			h.Log.Error(
				"Failed to clean up orphaned PDF",
				slog.String("storage_key", storageKey),
				slog.String("error", cleanupErr.Error()),
			)
		}

		cleanupCancel()

		respondError(
			c,
			http.StatusInternalServerError,
			"document_save_failed",
			"Could not save document, initial processing job, and audit records",
		)
		return
	}

	response := gin.H{
		"id":           documentID.Hex(),
		"documentType": documentType,
		"filename":     filename,
		"sizeBytes":    len(fileBytes),
		"sha256":       checksum,
		"pageCount":    pageCount,
		"processing": gin.H{
			"status": "queued",
		},
		"currentJobId": jobID.Hex(),
		"verification": gin.H{
			"status": "not_reviewed",
		},
		"createdAt": now,
		"duplicate": len(duplicateIDs) > 0,
	}

	if len(duplicateIDs) > 0 {
		response["warning"] = "A document with the same SHA-256 checksum already exists"
		response["matchingDocumentIds"] = duplicateIDs
	}

	c.JSON(http.StatusCreated, response)
}

func (h *DocumentHandler) List(c *gin.Context) {
	page, err := strconv.ParseInt(c.DefaultQuery("page", "1"), 10, 64)
	if err != nil || page < 1 {
		respondError(c, http.StatusBadRequest, "invalid_page", "page must be a positive integer")
		return
	}

	pageSize, err := strconv.ParseInt(c.DefaultQuery("pageSize", "20"), 10, 64)
	if err != nil || pageSize < 1 || pageSize > 100 {
		respondError(c, http.StatusBadRequest, "invalid_page_size", "pageSize must be between 1 and 100")
		return
	}

	documentType := strings.TrimSpace(c.Query("documentType"))
	if documentType != "" && !validDocumentType(documentType) {
		respondError(c, http.StatusBadRequest, "invalid_document_type", "Unsupported document type")
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	skip := (page - 1) * pageSize

	documents, total, err := h.Documents.List(
		ctx,
		documentType,
		skip,
		pageSize,
	)
	if err != nil {
		h.Log.Error("Document listing failed", slog.String("error", err.Error()))
		respondError(c, http.StatusInternalServerError, "document_list_failed", "Could not retrieve documents")
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data": documents,
		"pagination": gin.H{
			"page":       page,
			"pageSize":   pageSize,
			"total":      total,
			"totalPages": (total + pageSize - 1) / pageSize,
		},
	})
}

func (h *DocumentHandler) Get(c *gin.Context) {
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

	var document *models.Document

	includeDeleted := strings.EqualFold(
		c.Query("includeDeleted"),
		"true",
	)

	if includeDeleted {
		document, err = h.Documents.FindByIDIncludingQuarantined(ctx, id)
	} else {
		document, err = h.Documents.FindByID(ctx, id)
	}

	if err != nil {
		h.Log.Error(
			"Document retrieval failed",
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

	c.JSON(http.StatusOK, gin.H{
		"data": document,
	})
}
