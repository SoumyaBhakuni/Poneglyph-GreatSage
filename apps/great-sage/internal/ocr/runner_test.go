package ocr

import (
	"context"
	"testing"
	"time"
)

func TestRunner_NewDefaults(t *testing.T) {
	r := NewRunner("", "", nil, 0)
	if r.tesseractPath != "tesseract" {
		t.Fatalf("expected default tesseract path, got %q", r.tesseractPath)
	}
	if len(r.languages) != 1 || r.languages[0] != "eng" {
		t.Fatalf("expected default language [eng], got %v", r.languages)
	}
	if r.dpi != 300 {
		t.Fatalf("expected default dpi 300, got %d", r.dpi)
	}
}

func TestRunner_EmptyPagesReturnsEmptySlice(t *testing.T) {
	r := NewRunner("tesseract", "/usr/bin", []string{"eng"}, 15*time.Second)
	res, err := r.OCRPages(context.Background(), "/nonexistent.pdf", t.TempDir(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res) != 0 {
		t.Fatalf("expected 0 results, got %d", len(res))
	}
}
