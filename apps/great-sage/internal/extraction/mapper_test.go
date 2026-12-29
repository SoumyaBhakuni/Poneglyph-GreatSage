package extraction

import (
	"testing"

	contracts "github.com/SoumyaBhakuni/poneglyph-great-sage/packages/shared-contracts/generated/go"
)

func TestClassifyAndPayloadMapping(t *testing.T) {
	idClass := ClassifyHeuristic("Passport No: X123 Date of Birth: 1990-01-01", "")
	if idClass.SchemaVersion != contracts.SchemaIdentificationDocumentV1 {
		t.Fatalf("expected id schema, got %q", idClass.SchemaVersion)
	}

	payload := BuildCompletedPayload(CompletedInput{
		JobID:                "job-1",
		DocumentID:           "doc-1",
		DispatchVersion:      1,
		Attempt:              1,
		WorkerID:             "worker-1",
		ProcessingRunID:      "run-1",
		Classification:       idClass,
		Provider:             "local",
		ModelVersion:         "qwen2.5:7b",
		PromptVersion:        "v1",
		ParsedOutput:         map[string]any{"holderName": "Test User"},
		ConfiguredTrainingOK: true,
	})

	if payload.EligibleForTraining {
		t.Fatal("identification_document must default eligibleForTraining to false")
	}

	failed := BuildFailedPayload("job-1", "doc-1", 1, 1, "worker-1", "run-1", "ocr", "OCR_FAILED", "timeout", true)
	if !failed.Retryable || failed.ErrorCode != "OCR_FAILED" {
		t.Fatalf("unexpected failed payload: %+v", failed)
	}
}
