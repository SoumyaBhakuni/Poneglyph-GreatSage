package document

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var (
	ErrDownloadTooLarge = errors.New("downloaded document exceeds maximum allowed size")
	ErrChecksumMismatch = errors.New("downloaded document sha256 mismatch")
	ErrInvalidPDFHeader = errors.New("downloaded file is not a valid PDF")
	ErrEmptyDownload    = errors.New("downloaded document is empty")
)

type DownloadOptions struct {
	URL            string
	ExpectedSHA256 string
	MaxBytes       int64
	TempRoot       string
	RunID          string
	Timeout        time.Duration
}

type DownloadedFile struct {
	Path      string
	SizeBytes int64
	SHA256    string
	Cleanup   func() error
}

type Downloader struct {
	client *http.Client
}

func NewDownloader(timeout time.Duration) *Downloader {
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	return &Downloader{
		client: &http.Client{Timeout: timeout},
	}
}

func (d *Downloader) Download(ctx context.Context, opts DownloadOptions) (*DownloadedFile, error) {
	if strings.TrimSpace(opts.URL) == "" {
		return nil, fmt.Errorf("download url is required")
	}
	if opts.MaxBytes <= 0 {
		return nil, fmt.Errorf("max bytes must be positive")
	}
	if strings.TrimSpace(opts.TempRoot) == "" {
		return nil, fmt.Errorf("temp root is required")
	}
	if strings.TrimSpace(opts.RunID) == "" {
		return nil, fmt.Errorf("run id is required")
	}

	dir := filepath.Join(opts.TempRoot, filepath.Clean(opts.RunID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create temp dir: %w", err)
	}
	cleanup := func() error { return os.RemoveAll(dir) }

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, opts.URL, nil)
	if err != nil {
		_ = cleanup()
		return nil, fmt.Errorf("build download request: %w", err)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		_ = cleanup()
		return nil, fmt.Errorf("download document: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_ = cleanup()
		return nil, fmt.Errorf("download failed with status %d", resp.StatusCode)
	}

	outPath := filepath.Join(dir, "original.pdf")
	f, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		_ = cleanup()
		return nil, fmt.Errorf("create temp pdf: %w", err)
	}

	hasher := sha256.New()
	limited := io.LimitReader(resp.Body, opts.MaxBytes+1)
	written, err := io.Copy(io.MultiWriter(f, hasher), limited)
	closeErr := f.Close()
	if err != nil {
		_ = cleanup()
		return nil, fmt.Errorf("write temp pdf: %w", err)
	}
	if closeErr != nil {
		_ = cleanup()
		return nil, fmt.Errorf("close temp pdf: %w", closeErr)
	}
	if written == 0 {
		_ = cleanup()
		return nil, ErrEmptyDownload
	}
	if written > opts.MaxBytes {
		_ = cleanup()
		return nil, ErrDownloadTooLarge
	}

	actualSHA := hex.EncodeToString(hasher.Sum(nil))
	if expected := strings.ToLower(strings.TrimSpace(opts.ExpectedSHA256)); expected != "" && actualSHA != expected {
		_ = cleanup()
		return nil, fmt.Errorf("%w: expected %s got %s", ErrChecksumMismatch, expected, actualSHA)
	}

	if err := verifyPDFHeader(outPath); err != nil {
		_ = cleanup()
		return nil, err
	}

	return &DownloadedFile{
		Path:      outPath,
		SizeBytes: written,
		SHA256:    actualSHA,
		Cleanup:   cleanup,
	}, nil
}

func verifyPDFHeader(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	var hdr [5]byte
	n, err := io.ReadFull(f, hdr[:])
	if err != nil || n < 5 || string(hdr[:]) != "%PDF-" {
		return ErrInvalidPDFHeader
	}
	return nil
}
