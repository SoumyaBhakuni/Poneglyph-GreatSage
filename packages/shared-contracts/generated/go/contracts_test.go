package contracts

import (
	"encoding/json"
	"testing"
)

func TestEventConstantsAndPayloadJSONTags(t *testing.T) {
	if EventExtractionCompleted != "extraction.completed" {
		t.Fatalf("EventExtractionCompleted = %q", EventExtractionCompleted)
	}
	if EventExtractionFailed != "extraction.failed" {
		t.Fatalf("EventExtractionFailed = %q", EventExtractionFailed)
	}
	if SchemaVersionV1 != "1.0" {
		t.Fatalf("SchemaVersionV1 = %q", SchemaVersionV1)
	}

	completed := ExtractionCompletedPayload{
		JobID:                   "job-1",
		DocumentID:              "doc-1",
		DispatchVersion:         1,
		Attempt:                 1,
		WorkerID:                "worker-1",
		ProcessingRunID:         "run-1",
		DocumentClassification:    "bill",
		ExtractionSchemaVersion: SchemaBillV1,
		ModelVersion:            "qwen2.5:7b",
		PromptVersion:           "v1",
		OriginalAIOutput:        map[string]any{"total": 10},
		FieldEvidence:           []map[string]any{},
		Confidence:              map[string]any{"overall": 0.9},
		EntitySuggestions:       []map[string]any{},
		RelationshipSuggestions: []map[string]any{},
		ProcessingMetadata:      map[string]any{"pages": 1},
		EligibleForTraining:     false,
	}

	raw, err := json.Marshal(completed)
	if err != nil {
		t.Fatalf("marshal completed payload: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal completed payload: %v", err)
	}
	for _, key := range []string{
		"jobId", "documentId", "dispatchVersion", "attempt", "workerId",
		"processingRunId", "documentClassification", "extractionSchemaVersion",
		"modelVersion", "promptVersion", "originalAiOutput", "fieldEvidence",
		"confidence", "entitySuggestions", "relationshipSuggestions",
		"processingMetadata", "eligibleForTraining",
	} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("missing required JSON field %q", key)
		}
	}
}