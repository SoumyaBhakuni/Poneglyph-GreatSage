package ocr

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Runner struct {
	tesseractPath string
	popplerDir    string
	languages     []string
	perPageTime   time.Duration
	dpi           int
}

func NewRunner(tesseractPath, popplerDir string, languages []string, perPageTimeout time.Duration) *Runner {
	if strings.TrimSpace(tesseractPath) == "" {
		tesseractPath = "tesseract"
	}
	if len(languages) == 0 {
		languages = []string{"eng"}
	}
	if perPageTimeout <= 0 {
		perPageTimeout = 15 * time.Second
	}
	return &Runner{
		tesseractPath: tesseractPath,
		popplerDir:    strings.TrimSpace(popplerDir),
		languages:     append([]string(nil), languages...),
		perPageTime:   perPageTimeout,
		dpi:           300,
	}
}

func (r *Runner) popplerBin(name string) string {
	if r.popplerDir == "" {
		return name
	}
	return filepath.Join(r.popplerDir, name)
}

func (r *Runner) OCRPages(ctx context.Context, pdfPath string, workDir string, pageNumbers []int) ([]PageResult, error) {
	if len(pageNumbers) == 0 {
		return []PageResult{}, nil
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		return nil, fmt.Errorf("create ocr work dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	langArg := strings.Join(r.languages, "+")
	results := make([]PageResult, 0, len(pageNumbers))

	for _, p := range pageNumbers {
		pageCtx, cancel := context.WithTimeout(ctx, r.perPageTime)
		prefix := filepath.Join(workDir, fmt.Sprintf("page-%d", p))

		renderCmd := exec.CommandContext(
			pageCtx,
			r.popplerBin("pdftoppm"),
			"-png",
			"-r", strconv.Itoa(r.dpi),
			"-f", strconv.Itoa(p),
			"-l", strconv.Itoa(p),
			"-singlefile",
			pdfPath,
			prefix,
		)
		var renderErr bytes.Buffer
		renderCmd.Stderr = &renderErr
		if err := renderCmd.Run(); err != nil {
			cancel()
			results = append(results, PageResult{
				PageNumber: p,
				ErrorCode:  "OCR_RENDER_FAILED",
				ErrorMsg:   strings.TrimSpace(renderErr.String()),
			})
			continue
		}

		imgPath := prefix + ".png"
		var stdout, stderr bytes.Buffer
		ocrCmd := exec.CommandContext(
			pageCtx,
			r.tesseractPath,
			imgPath,
			"stdout",
			"-l", langArg,
			"--psm", "3",
		)
		ocrCmd.Stdout = &stdout
		ocrCmd.Stderr = &stderr
		err := ocrCmd.Run()
		cancel()
		_ = os.Remove(imgPath)

		if err != nil {
			results = append(results, PageResult{
				PageNumber: p,
				ErrorCode:  "OCR_FAILED",
				ErrorMsg:   strings.TrimSpace(stderr.String()),
			})
			continue
		}

		results = append(results, PageResult{
			PageNumber: p,
			Text:       strings.TrimSpace(stdout.String()),
			Confidence: 0,
		})
	}

	return results, nil
}
