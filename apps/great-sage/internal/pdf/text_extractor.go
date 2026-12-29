package pdf

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

type TextExtractor struct {
	inspector      *Inspector
	minCharsPage   int
	extractTimeout time.Duration
}

func NewTextExtractor(inspector *Inspector, minCharsPerPage int, timeout time.Duration) *TextExtractor {
	if minCharsPerPage <= 0 {
		minCharsPerPage = 24
	}
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	return &TextExtractor{
		inspector:      inspector,
		minCharsPage:   minCharsPerPage,
		extractTimeout: timeout,
	}
}

func (e *TextExtractor) ExtractPages(ctx context.Context, pdfPath string, pageCount int) ([]Page, error) {
	if pageCount <= 0 {
		return []Page{}, nil
	}

	pages := make([]Page, 0, pageCount)
	for p := 1; p <= pageCount; p++ {
		pageCtx, cancel := context.WithTimeout(ctx, e.extractTimeout)
		cmd := exec.CommandContext(
			pageCtx,
			e.inspector.toolPath("pdftotext"),
			"-f", fmt.Sprintf("%d", p),
			"-l", fmt.Sprintf("%d", p),
			"-enc", "UTF-8",
			pdfPath,
			"-",
		)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		cancel()

		if err != nil {
			pages = append(pages, Page{
				PageNumber: p,
				Source:     TextSourceEmbedded,
				NeedsOCR:   true,
				ErrorCode:  "PDF_TEXT_EXTRACT_FAILED",
			})
			continue
		}

		text := strings.TrimSpace(stdout.String())
		needsOCR := len([]rune(text)) < e.minCharsPage
		pages = append(pages, Page{
			PageNumber: p,
			Text:       text,
			Source:     TextSourceEmbedded,
			NeedsOCR:   needsOCR,
		})
	}
	return pages, nil
}
