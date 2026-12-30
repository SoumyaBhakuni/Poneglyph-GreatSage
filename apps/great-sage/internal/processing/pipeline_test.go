package processing

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNewPipelineAppliesRequiredProcessingDefaults(t *testing.T) {
	p := NewPipeline(Options{}, nil)

	if p.opts.MaxFileSize <= 0 {
		t.Fatal("MaxFileSize must be positive")
	}

	if p.opts.MaxPageCount <= 0 {
		t.Fatal("MaxPageCount must be positive")
	}

	if p.opts.TempRoot == "" {
		t.Fatal("TempRoot must not be empty")
	}

	if p.opts.MaxFileSize != 50*1024*1024 {
		t.Fatalf(
			"MaxFileSize = %d, want 50 MiB",
			p.opts.MaxFileSize,
		)
	}

	if p.opts.MaxPageCount != 500 {
		t.Fatalf(
			"MaxPageCount = %d, want 500",
			p.opts.MaxPageCount,
		)
	}

	if p.opts.TempRoot != filepath.Join(os.TempDir(), "great-sage") {
		t.Fatalf("unexpected TempRoot %q", p.opts.TempRoot)
	}

	if p.opts.InspectTime != 30*time.Second ||
		p.opts.ExtractTime != 60*time.Second ||
		p.opts.OCRPageTime != 15*time.Second ||
		p.opts.DownloadTime != 60*time.Second {
		t.Fatal("pipeline stage timeout defaults were not applied")
	}
}
