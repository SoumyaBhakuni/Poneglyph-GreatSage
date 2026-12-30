package document

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestDownloader_ValidPDFAndChecksum(t *testing.T) {
	payload := []byte("%PDF-1.4\n1 0 obj\n<< /Type /Catalog >>\nendobj\n%%EOF\n")
	sum := sha256.Sum256(payload)
	expectedHex := hex.EncodeToString(sum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	dl := NewDownloader(5 * time.Second)
	res, err := dl.Download(context.Background(), DownloadOptions{
		URL:            srv.URL,
		ExpectedSHA256: expectedHex,
		MaxBytes:       1024,
		TempRoot:       t.TempDir(),
		RunID:          "run-valid",
		Timeout:        5 * time.Second,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer func() { _ = res.Cleanup() }()

	if res.SHA256 != expectedHex {
		t.Fatalf("sha256 mismatch: got %s want %s", res.SHA256, expectedHex)
	}
	if res.SizeBytes != int64(len(payload)) {
		t.Fatalf("size mismatch: got %d want %d", res.SizeBytes, len(payload))
	}
	if _, err := os.Stat(res.Path); err != nil {
		t.Fatalf("downloaded file missing: %v", err)
	}
}

func TestDownloader_RejectsOversizedAndInvalidHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("NOT-A-PDF-0123456789"))
	}))
	defer srv.Close()

	dl := NewDownloader(5 * time.Second)
	tempRoot := t.TempDir()

	_, err := dl.Download(context.Background(), DownloadOptions{
		URL:      srv.URL,
		MaxBytes: 8,
		TempRoot: tempRoot,
		RunID:    "run-oversized",
	})
	if !errors.Is(err, ErrDownloadTooLarge) {
		t.Fatalf("expected ErrDownloadTooLarge, got %v", err)
	}

	_, err = dl.Download(context.Background(), DownloadOptions{
		URL:      srv.URL,
		MaxBytes: 1024,
		TempRoot: tempRoot,
		RunID:    "run-header",
	})
	if !errors.Is(err, ErrInvalidPDFHeader) {
		t.Fatalf("expected ErrInvalidPDFHeader, got %v", err)
	}
}
