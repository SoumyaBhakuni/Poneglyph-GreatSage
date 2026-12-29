package contracts

import "time"

const (
	EventProcessingJobRequested             = "processing.job_requested"
	EventProcessingJobRetryRequested        = "processing.job_retry_requested"
	EventProcessingJobManualRetryRequested  = "processing.job_manual_retry_requested"
	EventExtractionCompleted                = "extraction.completed"
	EventExtractionFailed                   = "extraction.failed"
	SchemaVersionV1                         = "1.0"
)

type Envelope struct {
	EventID       string         `json:"eventId"`
	EventType     string         `json:"eventType"`
	SchemaVersion string         `json:"schemaVersion"`
	Source        string         `json:"source"`
	OccurredAt    time.Time      `json:"occurredAt"`
	CorrelationID string         `json:"correlationId"`
	Payload       map[string]any `json:"payload"`
}

type ProcessingJobDispatchPayload struct {
	JobID                 string  `json:"jobId"`
	DocumentID            string  `json:"documentId"`
	DispatchVersion       int     `json:"dispatchVersion"`
	Attempt               int     `json:"attempt"`
	RequestedDocumentType string  `json:"requestedDocumentType"`
	PreviousErrorCode     *string `json:"previousErrorCode,omitempty"`
	RetryReason           *string `json:"retryReason,omitempty"`
	PreviousJobID         *string `json:"previousJobId,omitempty"`
	RequestedBy           *string `json:"requestedBy,omitempty"`
}

type ExtractionCompletedPayload struct {
	JobID                   string           `json:"jobId"`
	DocumentID              string           `json:"documentId"`
	DispatchVersion         int              `json:"dispatchVersion"`
	Attempt                 int              `json:"attempt"`
	WorkerID                string           `json:"workerId"`
	ProcessingRunID         string           `json:"processingRunId"`
	DocumentClassification    string           `json:"documentClassification"`
	ExtractionSchemaVersion string           `json:"extractionSchemaVersion"`
	ModelVersion            string           `json:"modelVersion"`
	PromptVersion           string           `json:"promptVersion"`
	OriginalAIOutput        map[string]any   `json:"originalAiOutput"`
	FieldEvidence           []map[string]any `json:"fieldEvidence"`
	Confidence              map[string]any   `json:"confidence"`
	EntitySuggestions       []map[string]any `json:"entitySuggestions"`
	RelationshipSuggestions []map[string]any `json:"relationshipSuggestions"`
	ProcessingMetadata      map[string]any   `json:"processingMetadata"`
	EligibleForTraining     bool             `json:"eligibleForTraining"`
}

type ExtractionFailedPayload struct {
	JobID           string         `json:"jobId"`
	DocumentID      string         `json:"documentId"`
	DispatchVersion int            `json:"dispatchVersion"`
	Attempt         int            `json:"attempt"`
	WorkerID        string         `json:"workerId"`
	ProcessingRunID string         `json:"processingRunId"`
	ErrorCode       string         `json:"errorCode"`
	ErrorMessage    string         `json:"errorMessage"`
	FailedStage     string         `json:"failedStage"`
	Retryable       bool           `json:"retryable"`
	Metadata        map[string]any `json:"metadata,omitempty"`
}