package extraction

import (
	"fmt"
	"strings"

	contracts "github.com/SoumyaBhakuni/poneglyph-great-sage/packages/shared-contracts/generated/go"
)

type ClassificationResult struct {
	DocumentType  string  `json:"documentType"`
	SchemaVersion string  `json:"schemaVersion"`
	Confidence    float64 `json:"confidence"`
	Rationale     string  `json:"rationale,omitempty"`
}

func ResolveSchemaVersion(docType string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(docType))
	normalized = strings.ReplaceAll(normalized, "-", "_")
	ver, ok := contracts.SupportedSchemaVersions[normalized]
	return ver, ok
}

func ClassifyHeuristic(text string, hint string) ClassificationResult {
	if ver, ok := ResolveSchemaVersion(hint); ok {
		normalized := strings.ToLower(strings.TrimSpace(hint))
		normalized = strings.ReplaceAll(normalized, "-", "_")
		return ClassificationResult{
			DocumentType:  normalized,
			SchemaVersion: ver,
			Confidence:    0.75,
			Rationale:     "matched requestedDocumentType hint",
		}
	}

	lower := strings.ToLower(text)
	switch {
	case strings.Contains(lower, "invoice") || strings.Contains(lower, "gstin") || strings.Contains(lower, "subtotal") || strings.Contains(lower, "amount due"):
		return ClassificationResult{
			DocumentType:  "bill",
			SchemaVersion: contracts.SchemaBillV1,
			Confidence:    0.65,
			Rationale:     "matched billing keywords",
		}
	case strings.Contains(lower, "passport") || strings.Contains(lower, "driver's license") || strings.Contains(lower, "date of birth"):
		return ClassificationResult{
			DocumentType:  "identification_document",
			SchemaVersion: contracts.SchemaIdentificationDocumentV1,
			Confidence:    0.65,
			Rationale:     "matched identification keywords",
		}
	case strings.Contains(lower, "whereas") || strings.Contains(lower, "governing law") || strings.Contains(lower, "termination") || strings.Contains(lower, "agreement"):
		return ClassificationResult{
			DocumentType:  "agreement",
			SchemaVersion: contracts.SchemaAgreementV1,
			Confidence:    0.65,
			Rationale:     "matched agreement keywords",
		}
	default:
		return ClassificationResult{
			DocumentType:  "other",
			SchemaVersion: "generic.v1",
			Confidence:    0.4,
			Rationale:     "no initial schema keyword match",
		}
	}
}

func ComputeTrainingEligibility(docType string, configuredEligible bool) bool {
	normalized := strings.ToLower(strings.TrimSpace(docType))
	normalized = strings.ReplaceAll(normalized, "-", "_")
	if normalized == "identification_document" {
		return false
	}
	return configuredEligible
}

type CompletedInput struct {
	JobID                string
	DocumentID           string
	DispatchVersion      int
	Attempt              int
	WorkerID             string
	ProcessingRunID      string
	Classification       ClassificationResult
	Provider             string
	ModelVersion         string
	PromptVersion        string
	OutputSHA256         string
	ParsedOutput         map[string]any
	FieldEvidence        []map[string]any
	EntitySuggestions    []map[string]any
	RelationshipSuggests []map[string]any
	PageCount            int
	OCRPagesAttempted    int
	Warnings             []string
	ConfiguredTrainingOK bool
}

func BuildCompletedPayload(in CompletedInput) contracts.ExtractionCompletedPayload {
	parsed := in.ParsedOutput
	if parsed == nil {
		parsed = map[string]any{}
	}

	fieldEvidence := in.FieldEvidence
	if fieldEvidence == nil {
		fieldEvidence = []map[string]any{}
	}

	entities := in.EntitySuggestions
	if entities == nil {
		entities = []map[string]any{}
	}

	relationships := in.RelationshipSuggests
	if relationships == nil {
		relationships = []map[string]any{}
	}

	docType := in.Classification.DocumentType
	if docType == "" {
		docType = "other"
	}

	schemaVersion := in.Classification.SchemaVersion
	if schemaVersion == "" {
		schemaVersion = "generic.v1"
	}

	return contracts.ExtractionCompletedPayload{
		JobID:                   in.JobID,
		DocumentID:              in.DocumentID,
		DispatchVersion:         in.DispatchVersion,
		Attempt:                 in.Attempt,
		WorkerID:                in.WorkerID,
		ProcessingRunID:         in.ProcessingRunID,
		DocumentClassification:  docType,
		ExtractionSchemaVersion: schemaVersion,
		ModelVersion:            in.ModelVersion,
		PromptVersion:           in.PromptVersion,
		OriginalAIOutput:        parsed,
		FieldEvidence:           fieldEvidence,
		Confidence: map[string]any{
			"documentClassification": in.Classification.Confidence,
		},
		EntitySuggestions:       entities,
		RelationshipSuggestions: relationships,
		ProcessingMetadata: map[string]any{
			"provider":          in.Provider,
			"outputSha256":      in.OutputSHA256,
			"pageCount":         in.PageCount,
			"ocrPagesAttempted": in.OCRPagesAttempted,
			"warnings":          in.Warnings,
			"rationale":         in.Classification.Rationale,
		},
		EligibleForTraining: ComputeTrainingEligibility(docType, in.ConfiguredTrainingOK),
	}
}

func BuildFailedPayload(
	jobID, documentID string,
	dispatchVersion, attempt int,
	workerID, runID, stage, code, message string,
	retryable bool,
) contracts.ExtractionFailedPayload {
	return contracts.ExtractionFailedPayload{
		JobID:           jobID,
		DocumentID:      documentID,
		DispatchVersion: dispatchVersion,
		Attempt:         attempt,
		WorkerID:        workerID,
		ProcessingRunID: runID,
		ErrorCode:       strings.TrimSpace(code),
		ErrorMessage:    fmt.Sprintf("%s", strings.TrimSpace(message)),
		FailedStage:     strings.TrimSpace(stage),
		Retryable:       retryable,
	}
}
