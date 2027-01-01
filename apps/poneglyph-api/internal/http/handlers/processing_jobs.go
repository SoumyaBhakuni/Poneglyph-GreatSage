package handlers

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/jobs"
	"poneglyph-api/internal/repository"
)

type ProcessingJobHandler struct {
	Jobs *repository.ProcessingJobRepository
	Log  *slog.Logger
}

func NewProcessingJobHandler(
	jobRepository *repository.ProcessingJobRepository,
	log *slog.Logger,
) *ProcessingJobHandler {
	return &ProcessingJobHandler{
		Jobs: jobRepository,
		Log:  log,
	}
}

func (h *ProcessingJobHandler) List(c *gin.Context) {
	page, err := strconv.ParseInt(c.DefaultQuery("page", "1"), 10, 64)
	if err != nil || page < 1 {
		respondError(c, http.StatusBadRequest, "invalid_page", "page must be positive")
		return
	}

	pageSize, err := strconv.ParseInt(c.DefaultQuery("pageSize", "20"), 10, 64)
	if err != nil || pageSize < 1 || pageSize > 100 {
		respondError(c, http.StatusBadRequest, "invalid_page_size", "pageSize must be between 1 and 100")
		return
	}

	status := strings.TrimSpace(c.Query("status"))
	validStatuses := map[string]bool{
		"":                      true,
		jobs.StatusQueued:       true,
		jobs.StatusProcessing:   true,
		jobs.StatusSucceeded:    true,
		jobs.StatusFailed:       true,
		jobs.StatusDeadLettered: true,
		jobs.StatusCancelled:    true,
	}
	if !validStatuses[status] {
		respondError(c, http.StatusBadRequest, "invalid_status", "Unsupported processing job status")
		return
	}

	var documentID *bson.ObjectID
	if raw := c.Query("documentId"); raw != "" {
		id, parseErr := bson.ObjectIDFromHex(raw)
		if parseErr != nil {
			respondError(c, http.StatusBadRequest, "invalid_document_id", "documentId is invalid")
			return
		}
		documentID = &id
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	items, total, err := h.Jobs.List(
		ctx, status, documentID, (page-1)*pageSize, pageSize,
	)
	if err != nil {
		h.Log.Error("Processing job listing failed", slog.String("error", err.Error()))
		respondError(c, http.StatusInternalServerError, "job_list_failed", "Could not list processing jobs")
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data": items,
		"pagination": gin.H{
			"page":       page,
			"pageSize":   pageSize,
			"total":      total,
			"totalPages": (total + pageSize - 1) / pageSize,
		},
	})
}

func (h *ProcessingJobHandler) Get(c *gin.Context) {
	id, err := bson.ObjectIDFromHex(c.Param("id"))
	if err != nil {
		respondError(c, http.StatusBadRequest, "invalid_job_id", "Processing job ID is invalid")
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	job, err := h.Jobs.FindByID(ctx, id)
	if err != nil {
		h.Log.Error("Processing job lookup failed", slog.String("error", err.Error()))
		respondError(c, http.StatusInternalServerError, "job_lookup_failed", "Could not retrieve processing job")
		return
	}
	if job == nil {
		respondError(c, http.StatusNotFound, "job_not_found", "Processing job was not found")
		return
	}

	c.JSON(http.StatusOK, gin.H{"data": job})
}

func (h *ProcessingJobHandler) Start(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	var request struct {
		Worker          string `json:"worker"`
		DispatchVersion int64  `json:"dispatchVersion"`
	}
	if err := c.ShouldBindJSON(&request); err != nil || strings.TrimSpace(request.Worker) == "" {
		respondError(c, http.StatusBadRequest, "invalid_start_request", "worker and dispatchVersion are required")
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()

	job, err := h.Jobs.Start(ctx, id, request.Worker, request.DispatchVersion)
	if err != nil {
		respondError(c, http.StatusConflict, "job_start_rejected", err.Error())
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data":       job,
		"leaseToken": job.LeaseToken,
	})
}

func (h *ProcessingJobHandler) Heartbeat(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	var request struct {
		Worker     string `json:"worker"`
		LeaseToken string `json:"leaseToken"`
	}
	if err := c.ShouldBindJSON(&request); err != nil ||
		strings.TrimSpace(request.Worker) == "" ||
		strings.TrimSpace(request.LeaseToken) == "" {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_heartbeat_request",
			"worker and leaseToken are required",
		)
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	if err := h.Jobs.Heartbeat(
		ctx,
		id,
		request.Worker,
		request.LeaseToken,
	); err != nil {
		respondError(c, http.StatusConflict, "heartbeat_rejected", err.Error())
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "Processing job lease renewed"})
}

func (h *ProcessingJobHandler) Complete(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	var request struct {
		Worker     string `json:"worker"`
		LeaseToken string `json:"leaseToken"`
	}
	if err := c.ShouldBindJSON(&request); err != nil || strings.TrimSpace(request.Worker) == "" {
		respondError(c, http.StatusBadRequest, "invalid_complete_request", "worker is required")
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()

	if err := h.Jobs.Complete(
		ctx,
		id,
		request.Worker,
		request.LeaseToken,
	); err != nil {
		respondError(c, http.StatusConflict, "job_completion_rejected", err.Error())
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "Processing job completed", "status": jobs.StatusSucceeded})
}

func (h *ProcessingJobHandler) Fail(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	var request struct {
		Worker       string `json:"worker"`
		LeaseToken   string `json:"leaseToken"`
		ErrorCode    string `json:"errorCode"`
		ErrorMessage string `json:"errorMessage"`
	}
	if err := c.ShouldBindJSON(&request); err != nil ||
		strings.TrimSpace(request.Worker) == "" ||
		strings.TrimSpace(request.LeaseToken) == "" ||
		strings.TrimSpace(request.ErrorMessage) == "" {
		respondError(
			c,
			http.StatusBadRequest,
			"invalid_failure_request",
			"worker, leaseToken and errorMessage are required",
		)
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()

	status, next, err := h.Jobs.Fail(
		ctx,
		id,
		request.Worker,
		request.LeaseToken,
		request.ErrorCode,
		request.ErrorMessage,
	)
	if err != nil {
		respondError(c, http.StatusConflict, "job_failure_rejected", err.Error())
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"message":       "Processing attempt recorded",
		"status":        status,
		"nextAttemptAt": next,
	})
}

func (h *ProcessingJobHandler) Cancel(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()

	if err := h.Jobs.Cancel(ctx, id); err != nil {
		respondError(c, http.StatusConflict, "job_cancellation_rejected", err.Error())
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"message": "Processing job cancelled",
		"status":  jobs.StatusCancelled,
	})
}

func (h *ProcessingJobHandler) Retry(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()

	job, err := h.Jobs.ManualRetry(ctx, id)
	if err != nil {
		respondError(c, http.StatusConflict, "manual_retry_rejected", err.Error())
		return
	}

	c.JSON(http.StatusCreated, gin.H{
		"message": "A new processing job was created",
		"data":    job,
	})
}

func parseJobID(c *gin.Context) (bson.ObjectID, bool) {
	id, err := bson.ObjectIDFromHex(c.Param("id"))
	if err != nil {
		respondError(c, http.StatusBadRequest, "invalid_job_id", "Processing job ID is invalid")
		return bson.NilObjectID, false
	}
	return id, true
}

func (h *ProcessingJobHandler) Control(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()

	job, err := h.Jobs.FindByID(ctx, id)
	if err != nil {
		h.Log.Error("Processing job control lookup failed", slog.String("error", err.Error()))
		respondError(c, http.StatusInternalServerError, "job_lookup_failed", "Could not retrieve processing job")
		return
	}
	if job == nil {
		respondError(c, http.StatusNotFound, "job_not_found", "Processing job was not found")
		return
	}

	now := time.Now().UTC()
	leaseValid := job.Status == jobs.StatusProcessing &&
		!job.CancelRequested &&
		job.LeaseExpiresAt != nil &&
		now.Before(*job.LeaseExpiresAt)

	c.JSON(http.StatusOK, gin.H{
		"jobId":           job.ID.Hex(),
		"status":          job.Status,
		"dispatchVersion": job.DispatchVersion,
		"cancelRequested": job.CancelRequested,
		"leaseValid":      leaseValid,
	})
}
