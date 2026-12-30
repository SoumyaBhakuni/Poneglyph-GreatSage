package pdf

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

var (
	ErrEncryptedPDF   = errors.New("pdf is encrypted")
	ErrPageLimit      = errors.New("pdf exceeds configured page count limit")
	ErrInvalidPDFInfo = errors.New("unable to inspect pdf metadata")
)

type Inspector struct {
	popplerDir string
	timeout    time.Duration
}

func NewInspector(popplerDir string, timeout time.Duration) *Inspector {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &Inspector{
		popplerDir: strings.TrimSpace(popplerDir),
		timeout:    timeout,
	}
}

func (i *Inspector) toolPath(bin string) string {
	if i.popplerDir == "" {
		return bin
	}
	return filepath.Join(i.popplerDir, bin)
}

func (i *Inspector) Inspect(ctx context.Context, pdfPath string, maxPages int) (*DocumentInspection, error) {
	ctx, cancel := context.WithTimeout(ctx, i.timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, i.toolPath("pdfinfo"), pdfPath)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.ToLower(stderr.String())
		if strings.Contains(msg, "encrypted") || strings.Contains(msg, "incorrect password") {
			return nil, fmt.Errorf("%w: %s", ErrEncryptedPDF, strings.TrimSpace(stderr.String()))
		}
		return nil, fmt.Errorf("%w: %v (%s)", ErrInvalidPDFInfo, err, strings.TrimSpace(stderr.String()))
	}

	info := &DocumentInspection{Metadata: map[string]string{}}
	for _, line := range strings.Split(stdout.String(), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key := strings.TrimSpace(k)
		val := strings.TrimSpace(v)
		info.Metadata[key] = val

		switch key {
		case "Pages":
			n, err := strconv.Atoi(val)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("%w: invalid Pages value %q", ErrInvalidPDFInfo, val)
			}
			info.PageCount = n
		case "Encrypted":
			info.Encrypted = strings.HasPrefix(strings.ToLower(val), "yes")
		case "Title":
			info.Title = val
		case "Author":
			info.Author = val
		}
	}

	if info.Encrypted {
		return nil, ErrEncryptedPDF
	}
	if maxPages > 0 && info.PageCount > maxPages {
		return nil, fmt.Errorf("%w: got %d, max %d", ErrPageLimit, info.PageCount, maxPages)
	}
	return info, nil
}
