package processing

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/document"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/ocr"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/pdf"
	"github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage/internal/poneglyph"
)

const (
	StageValidateJob      = "validate_job"
	StageFetchInput       = "fetch_processing_input"
	StageDownloadDocument = "download_document"
	StageInspectPDF       = "inspect_pdf"
	StageExtractText      = "extract_text"
	StageOCR              = "ocr"
	StageNormalizeText    = "normalize_text"
)

var ErrJobCancelledOrStale = errors.New("processing job is cancelled or stale")

type Options struct {
	WorkerID      string
	TempRoot      string
	MaxFileSize   int64
	MaxPageCount  int
	MinCharsPage  int
	PopplerDir    string
	TesseractPath string
	OCRLanguages  []string
	InspectTime   time.Duration
	ExtractTime   time.Duration
	OCRPageTime   time.Duration
	DownloadTime  time.Duration
	Logger        *slog.Logger
}

type PageContent struct {
	PageNumber    int      `json:"pageNumber"`
	Text          string   `json:"text"`
	Source        string   `json:"source"`
	OCRUsed       bool     `json:"ocrUsed"`
	OCRConfidence *float64 `json:"ocrConfidence,omitempty"`
	ErrorCode     string   `json:"errorCode,omitempty"`
}

type Result struct {
	RunID             string                             `json:"runId"`
	JobID             string                             `json:"jobId"`
	DocumentID        string                             `json:"documentId"`
	DispatchVersion   int64                              `json:"dispatchVersion"`
	Attempt           int                                `json:"attempt"`
	DocumentSHA256    string                             `json:"documentSha256"`
	DocumentSizeBytes int64                              `json:"documentSizeBytes"`
	Inspection        *pdf.DocumentInspection            `json:"inspection"`
	Pages             []PageContent                      `json:"pages"`
	NormalizedText    string                             `json:"normalizedText"`
	OCRPagesAttempted []int                              `json:"ocrPagesAttempted"`
	Warnings          []string                           `json:"warnings"`
	ProcessingInput   *poneglyph.ProcessingInputResponse `json:"-"`
}

type StageError struct {
	Stage     string
	Code      string
	Message   string
	Retryable bool
	Cause     error
}

func (e *StageError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %s: %v", e.Stage, e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s: %s", e.Stage, e.Code, e.Message)
}

func (e *StageError) Unwrap() error {
	return e.Cause
}

type JobRequest struct {
	EventType             string
	JobID                 string
	DocumentID            string
	DispatchVersion       int64
	Attempt               int
	RequestedDocumentType string
	CorrelationID         string
}

type Pipeline struct {
	opts       Options
	poneglyph  *poneglyph.Client
	downloader *document.Downloader
	inspector  *pdf.Inspector
	extractor  *pdf.TextExtractor
	ocrRunner  *ocr.Runner
}

func NewPipeline(opts Options, client *poneglyph.Client) *Pipeline {
	if opts.MaxFileSize <= 0 {
		opts.MaxFileSize = 50 * 1024 * 1024
	}
	if strings.TrimSpace(opts.TempRoot) == "" {
		opts.TempRoot = filepath.Join(os.TempDir(), "great-sage")
	}
	if opts.MaxPageCount <= 0 {
		opts.MaxPageCount = 500
	}
	if opts.MinCharsPage <= 0 {
		opts.MinCharsPage = 24
	}
	if opts.InspectTime <= 0 {
		opts.InspectTime = 30 * time.Second
	}
	if opts.ExtractTime <= 0 {
		opts.ExtractTime = 60 * time.Second
	}
	if opts.OCRPageTime <= 0 {
		opts.OCRPageTime = 15 * time.Second
	}
	if opts.DownloadTime <= 0 {
		opts.DownloadTime = 60 * time.Second
	}

	inspector := pdf.NewInspector(opts.PopplerDir, opts.InspectTime)
	extractor := pdf.NewTextExtractor(inspector, opts.MinCharsPage, opts.ExtractTime)
	ocrRunner := ocr.NewRunner(opts.TesseractPath, opts.PopplerDir, opts.OCRLanguages, opts.OCRPageTime)

	return &Pipeline{
		opts:       opts,
		poneglyph:  client,
		downloader: document.NewDownloader(opts.DownloadTime),
		inspector:  inspector,
		extractor:  extractor,
		ocrRunner:  ocrRunner,
	}
}

func (p *Pipeline) checkJobControl(ctx context.Context, jobID string, expectedDispatchVersion int64) error {
	ctrl, err := p.poneglyph.GetJobControl(ctx, jobID)
	if err != nil {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "http 404") || strings.Contains(msg, "http 409") || strings.Contains(msg, "http 410") {
			return &StageError{
				Stage:     StageValidateJob,
				Code:      "JOB_CANCELLED_OR_STALE",
				Message:   err.Error(),
				Retryable: false,
				Cause:     ErrJobCancelledOrStale,
			}
		}
		return nil
	}
	if ctrl == nil {
		return nil
	}
	if ctrl.CancelRequested || !ctrl.LeaseValid {
		return &StageError{
			Stage:     StageValidateJob,
			Code:      "JOB_CANCELLED_OR_LEASE_INVALID",
			Message:   "job is no longer active or lease is invalid",
			Retryable: false,
			Cause:     ErrJobCancelledOrStale,
		}
	}
	if expectedDispatchVersion > 0 && ctrl.DispatchVersion > 0 && ctrl.DispatchVersion != expectedDispatchVersion {
		return &StageError{
			Stage:     StageValidateJob,
			Code:      "JOB_DISPATCH_SUPERSEDED",
			Message:   fmt.Sprintf("dispatchVersion mismatch: got %d, current %d", expectedDispatchVersion, ctrl.DispatchVersion),
			Retryable: false,
			Cause:     ErrJobCancelledOrStale,
		}
	}
	return nil
}

func (p *Pipeline) Run(ctx context.Context, runID string, req JobRequest) (*Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, &StageError{
			Stage:     StageValidateJob,
			Code:      "CONTEXT_CANCELLED",
			Message:   "processing cancelled before start",
			Retryable: true,
			Cause:     err,
		}
	}
	if strings.TrimSpace(req.JobID) == "" || strings.TrimSpace(req.DocumentID) == "" {
		return nil, &StageError{
			Stage:     StageValidateJob,
			Code:      "INVALID_JOB_REQUEST",
			Message:   "jobId and documentId are required",
			Retryable: false,
		}
	}
	if p.poneglyph == nil {
		return nil, &StageError{
			Stage:     StageFetchInput,
			Code:      "MISSING_PONEGLYPH_CLIENT",
			Message:   "poneglyph client is not configured",
			Retryable: false,
		}
	}

	if err := p.checkJobControl(ctx, req.JobID, req.DispatchVersion); err != nil {
		return nil, err
	}

	stageDone := p.startStage(runID, req.JobID, StageFetchInput)
	input, err := p.poneglyph.GetProcessingInput(ctx, req.DocumentID, req.JobID, req.DispatchVersion)
	stageDone(err)
	if err != nil {
		return nil, &StageError{
			Stage:     StageFetchInput,
			Code:      "PROCESSING_INPUT_FETCH_FAILED",
			Message:   "failed to fetch processing input from Poneglyph",
			Retryable: !errors.Is(err, context.Canceled),
			Cause:     err,
		}
	}
	if strings.TrimSpace(input.DownloadURL) == "" {
		return nil, &StageError{
			Stage:     StageFetchInput,
			Code:      "MISSING_DOWNLOAD_URL",
			Message:   "Poneglyph returned an empty downloadUrl",
			Retryable: false,
		}
	}

	stageDone = p.startStage(runID, req.JobID, StageDownloadDocument)
	downloaded, err := p.downloader.Download(ctx, document.DownloadOptions{
		URL:            input.DownloadURL,
		ExpectedSHA256: input.SHA256,
		MaxBytes:       p.opts.MaxFileSize,
		TempRoot:       p.opts.TempRoot,
		RunID:          runID,
		Timeout:        p.opts.DownloadTime,
	})
	stageDone(err)
	if err != nil {
		retryable := !errors.Is(err, document.ErrChecksumMismatch) &&
			!errors.Is(err, document.ErrInvalidPDFHeader) &&
			!errors.Is(err, document.ErrDownloadTooLarge) &&
			!errors.Is(err, document.ErrEmptyDownload)
		code := "DOCUMENT_DOWNLOAD_FAILED"
		switch {
		case errors.Is(err, document.ErrChecksumMismatch):
			code = "DOCUMENT_CHECKSUM_MISMATCH"
		case errors.Is(err, document.ErrInvalidPDFHeader):
			code = "INVALID_PDF_HEADER"
		case errors.Is(err, document.ErrDownloadTooLarge):
			code = "DOCUMENT_TOO_LARGE"
		case errors.Is(err, document.ErrEmptyDownload):
			code = "EMPTY_DOCUMENT"
		}
		return nil, &StageError{
			Stage:     StageDownloadDocument,
			Code:      code,
			Message:   err.Error(),
			Retryable: retryable,
			Cause:     err,
		}
	}
	defer func() { _ = downloaded.Cleanup() }()

	if err := ctx.Err(); err != nil {
		return nil, &StageError{
			Stage:     StageInspectPDF,
			Code:      "CONTEXT_CANCELLED",
			Message:   "processing cancelled before PDF inspection",
			Retryable: true,
			Cause:     err,
		}
	}
	if err := p.checkJobControl(ctx, req.JobID, req.DispatchVersion); err != nil {
		return nil, err
	}

	stageDone = p.startStage(runID, req.JobID, StageInspectPDF)
	inspection, err := p.inspector.Inspect(ctx, downloaded.Path, p.opts.MaxPageCount)
	stageDone(err)
	if err != nil {
		retryable := errors.Is(err, pdf.ErrInvalidPDFInfo)
		code := "PDF_INSPECTION_FAILED"
		switch {
		case errors.Is(err, pdf.ErrEncryptedPDF):
			code = "PDF_ENCRYPTED"
		case errors.Is(err, pdf.ErrPageLimit):
			code = "PDF_PAGE_LIMIT_EXCEEDED"
		}
		return nil, &StageError{
			Stage:     StageInspectPDF,
			Code:      code,
			Message:   err.Error(),
			Retryable: retryable,
			Cause:     err,
		}
	}

	stageDone = p.startStage(runID, req.JobID, StageExtractText)
	embeddedPages, err := p.extractor.ExtractPages(ctx, downloaded.Path, inspection.PageCount)
	stageDone(err)
	if err != nil {
		return nil, &StageError{
			Stage:     StageExtractText,
			Code:      "PDF_TEXT_EXTRACTION_FAILED",
			Message:   err.Error(),
			Retryable: true,
			Cause:     err,
		}
	}

	ocrNeeded := make([]int, 0)
	for _, pg := range embeddedPages {
		if pg.NeedsOCR {
			ocrNeeded = append(ocrNeeded, pg.PageNumber)
		}
	}

	ocrByPage := make(map[int]ocr.PageResult, len(ocrNeeded))
	warnings := make([]string, 0)
	if len(ocrNeeded) > 0 {
		if err := p.checkJobControl(ctx, req.JobID, req.DispatchVersion); err != nil {
			return nil, err
		}
		stageDone = p.startStage(runID, req.JobID, StageOCR)
		ocrWorkDir := filepath.Join(filepath.Dir(downloaded.Path), "ocr-work")
		ocrResults, ocrErr := p.ocrRunner.OCRPages(ctx, downloaded.Path, ocrWorkDir, ocrNeeded)
		stageDone(ocrErr)
		if ocrErr != nil {
			warnings = append(warnings, fmt.Sprintf("ocr batch error: %v", ocrErr))
		}
		for _, r := range ocrResults {
			ocrByPage[r.PageNumber] = r
		}
	}

	stageDone = p.startStage(runID, req.JobID, StageNormalizeText)
	pages := make([]PageContent, 0, len(embeddedPages))
	var normalizedBuilder strings.Builder
	for _, pg := range embeddedPages {
		out := PageContent{
			PageNumber: pg.PageNumber,
			Text:       pg.Text,
			Source:     string(pg.Source),
			ErrorCode:  pg.ErrorCode,
		}
		if pg.NeedsOCR {
			out.OCRUsed = true
			if r, ok := ocrByPage[pg.PageNumber]; ok {
				if r.ErrorCode != "" {
					out.ErrorCode = r.ErrorCode
					warnings = append(warnings, fmt.Sprintf("page %d ocr %s: %s", pg.PageNumber, r.ErrorCode, r.ErrorMsg))
				} else if strings.TrimSpace(r.Text) != "" {
					if strings.TrimSpace(pg.Text) == "" {
						out.Text = strings.TrimSpace(r.Text)
						out.Source = string(pdf.TextSourceOCR)
					} else {
						out.Text = strings.TrimSpace(pg.Text) + "\n" + strings.TrimSpace(r.Text)
						out.Source = string(pdf.TextSourceHybrid)
					}
					conf := r.Confidence
					out.OCRConfidence = &conf
					out.ErrorCode = ""
				}
			}
		}
		pages = append(pages, out)
		if normalizedBuilder.Len() > 0 {
			normalizedBuilder.WriteString("\n\n")
		}
		fmt.Fprintf(&normalizedBuilder, "--- PAGE %d (%s) ---\n%s", out.PageNumber, out.Source, out.Text)
	}
	stageDone(nil)

	return &Result{
		RunID:             runID,
		JobID:             req.JobID,
		DocumentID:        req.DocumentID,
		DispatchVersion:   req.DispatchVersion,
		Attempt:           req.Attempt,
		DocumentSHA256:    downloaded.SHA256,
		DocumentSizeBytes: downloaded.SizeBytes,
		Inspection:        inspection,
		Pages:             pages,
		NormalizedText:    normalizedBuilder.String(),
		OCRPagesAttempted: ocrNeeded,
		Warnings:          warnings,
		ProcessingInput:   input,
	}, nil
}

func (p *Pipeline) startStage(runID, jobID, stage string) func(error) {
	started := time.Now()
	if p.opts.Logger != nil {
		p.opts.Logger.Info("pipeline_stage_started", "run_id", runID, "job_id", jobID, "stage", stage)
	}
	return func(err error) {
		if p.opts.Logger == nil {
			return
		}
		if err != nil {
			p.opts.Logger.Error("pipeline_stage_failed",
				"run_id", runID, "job_id", jobID, "stage", stage,
				"duration_ms", time.Since(started).Milliseconds(), "error", err,
			)
		} else {
			p.opts.Logger.Info("pipeline_stage_completed",
				"run_id", runID, "job_id", jobID, "stage", stage,
				"duration_ms", time.Since(started).Milliseconds(),
			)
		}
	}
}
