package models

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// -----------------------------------------------------------------------------
// Common types
// -----------------------------------------------------------------------------

type Money struct {
	Amount   float64 `bson:"amount" json:"amount"`
	Currency string  `bson:"currency" json:"currency"`
}

type BoundingBox struct {
	X      float64 `bson:"x" json:"x"`
	Y      float64 `bson:"y" json:"y"`
	Width  float64 `bson:"width" json:"width"`
	Height float64 `bson:"height" json:"height"`
}

type ExtractionEvidence struct {
	Confidence  *float64     `bson:"confidence,omitempty" json:"confidence,omitempty"`
	Uncertain   bool         `bson:"uncertain" json:"uncertain"`
	Page        *int         `bson:"page,omitempty" json:"page,omitempty"`
	BoundingBox *BoundingBox `bson:"boundingBox,omitempty" json:"boundingBox,omitempty"`
	SourceSpan  string       `bson:"sourceSpan,omitempty" json:"sourceSpan,omitempty"`
}

// -----------------------------------------------------------------------------
// Documents
// -----------------------------------------------------------------------------

type Document struct {
	ID bson.ObjectID `bson:"_id,omitempty" json:"id"`

	OriginalFile OriginalFile `bson:"originalFile" json:"originalFile"`

	DocumentType string `bson:"documentType,omitempty" json:"documentType,omitempty"`

	Processing ProcessingState `bson:"processing" json:"processing"`

	Verification VerificationState `bson:"verification" json:"verification"`

	CurrentJobID         *bson.ObjectID `bson:"currentJobId,omitempty" json:"currentJobId,omitempty"`
	ActiveExtractionID   *bson.ObjectID `bson:"activeExtractionId,omitempty" json:"activeExtractionId,omitempty"`
	ApprovedExtractionID *bson.ObjectID `bson:"approvedExtractionId,omitempty" json:"approvedExtractionId,omitempty"`

	DeletionStatus string     `bson:"deletionStatus" json:"deletionStatus"`
	DeletedAt      *time.Time `bson:"deletedAt,omitempty" json:"deletedAt,omitempty"`

	CreatedAt time.Time `bson:"createdAt" json:"createdAt"`
	UpdatedAt time.Time `bson:"updatedAt" json:"updatedAt"`
}

type OriginalFile struct {
	OriginalFilename string `bson:"originalFilename" json:"originalFilename"`
	StorageProvider  string `bson:"storageProvider" json:"storageProvider"`
	StorageKey       string `bson:"storageKey" json:"storageKey"`
	ContentType      string `bson:"contentType" json:"contentType"`
	SizeBytes        int64  `bson:"sizeBytes" json:"sizeBytes"`
	SHA256           string `bson:"sha256" json:"sha256"`
	PageCount        *int   `bson:"pageCount,omitempty" json:"pageCount,omitempty"`
}

type ProcessingState struct {
	Status          string     `bson:"status" json:"status"`
	TerminalReason  string     `bson:"terminalReason,omitempty" json:"terminalReason,omitempty"`
	LastProcessedAt *time.Time `bson:"lastProcessedAt,omitempty" json:"lastProcessedAt,omitempty"`
}

type VerificationState struct {
	Status               string     `bson:"status" json:"status"`
	HasPendingExtraction bool       `bson:"hasPendingExtraction" json:"hasPendingExtraction"`
	VerifiedAt           *time.Time `bson:"verifiedAt,omitempty" json:"verifiedAt,omitempty"`
}

// -----------------------------------------------------------------------------
// Processing jobs
// -----------------------------------------------------------------------------

type ProcessingJob struct {
	ID         bson.ObjectID `bson:"_id,omitempty" json:"id"`
	DocumentID bson.ObjectID `bson:"documentId" json:"documentId"`

	Status  string `bson:"status" json:"status"`
	Attempt int    `bson:"attempt" json:"attempt"`

	MaxAttempts int `bson:"maxAttempts" json:"maxAttempts"`

	RequestedDocumentType string `bson:"requestedDocumentType,omitempty" json:"requestedDocumentType,omitempty"`

	FailureReason string `bson:"failureReason,omitempty" json:"failureReason,omitempty"`

	AttemptHistory []JobAttempt `bson:"attemptHistory" json:"attemptHistory"`

	CancelRequested bool `bson:"cancelRequested" json:"cancelRequested"`

	// Retry scheduling is owned by Poneglyph.
	NextAttemptAt *time.Time `bson:"nextAttemptAt,omitempty" json:"nextAttemptAt,omitempty"`

	// A worker lease prevents stale workers from completing an expired job.
	LeaseOwner      string     `bson:"leaseOwner,omitempty" json:"leaseOwner,omitempty"`
	LeaseTokenHash  string     `bson:"leaseTokenHash,omitempty" json:"-"`
	LeaseToken      string     `bson:"-" json:"-"`
	LeaseExpiresAt  *time.Time `bson:"leaseExpiresAt,omitempty" json:"leaseExpiresAt,omitempty"`
	LastHeartbeatAt *time.Time `bson:"lastHeartbeatAt,omitempty" json:"lastHeartbeatAt,omitempty"`

	// Dispatch fencing: incremented whenever a job is cancelled or superseded.
	DispatchVersion int64 `bson:"dispatchVersion" json:"dispatchVersion"`

	CreatedAt   time.Time  `bson:"createdAt" json:"createdAt"`
	UpdatedAt   time.Time  `bson:"updatedAt" json:"updatedAt"`
	StartedAt   *time.Time `bson:"startedAt,omitempty" json:"startedAt,omitempty"`
	CompletedAt *time.Time `bson:"completedAt,omitempty" json:"completedAt,omitempty"`
}

type JobAttempt struct {
	Attempt      int        `bson:"attempt" json:"attempt"`
	StartedAt    time.Time  `bson:"startedAt" json:"startedAt"`
	FinishedAt   *time.Time `bson:"finishedAt,omitempty" json:"finishedAt,omitempty"`
	Status       string     `bson:"status" json:"status"`
	ErrorCode    string     `bson:"errorCode,omitempty" json:"errorCode,omitempty"`
	ErrorMessage string     `bson:"errorMessage,omitempty" json:"errorMessage,omitempty"`
}

// -----------------------------------------------------------------------------
// Extraction results
// -----------------------------------------------------------------------------

type ExtractionResult struct {
	ID         bson.ObjectID `bson:"_id,omitempty" json:"id"`
	DocumentID bson.ObjectID `bson:"documentId" json:"documentId"`
	JobID      bson.ObjectID `bson:"jobId" json:"jobId"`

	Version int `bson:"version" json:"version"`

	DocumentType string `bson:"documentType" json:"documentType"`

	SchemaVersion string `bson:"schemaVersion" json:"schemaVersion"`

	ModelVersion string `bson:"modelVersion" json:"modelVersion"`

	// Preserve the exact structured result returned by Great Sage.
	OriginalAIOutput bson.M `bson:"originalAiOutput" json:"originalAiOutput"`

	// User corrections are stored separately.
	CorrectedData bson.M `bson:"correctedData,omitempty" json:"correctedData,omitempty"`

	// This is populated only when the extraction is approved.
	ApprovedData bson.M `bson:"approvedData,omitempty" json:"approvedData,omitempty"`

	Status string `bson:"status" json:"status"`

	EligibleForTraining bool `bson:"eligibleForTraining" json:"eligibleForTraining"`

	PromptVersion   string `bson:"promptVersion,omitempty" json:"promptVersion,omitempty"`
	ProcessingRunID string `bson:"processingRunId,omitempty" json:"processingRunId,omitempty"`
	WorkerID        string `bson:"workerId,omitempty" json:"workerId,omitempty"`

	Evidence []ExtractionEvidence `bson:"evidence,omitempty" json:"evidence,omitempty"`

	CreatedAt  time.Time  `bson:"createdAt" json:"createdAt"`
	UpdatedAt  time.Time  `bson:"updatedAt" json:"updatedAt"`
	ApprovedAt *time.Time `bson:"approvedAt,omitempty" json:"approvedAt,omitempty"`
}

// -----------------------------------------------------------------------------
// Canonical knowledge: constants, evidence and provenance
// -----------------------------------------------------------------------------

const (
	EntityStatusActive   = "active"
	EntityStatusMerged   = "merged"
	EntityStatusArchived = "archived"

	RelationshipStatusActive     = "active"
	RelationshipStatusInactive   = "inactive"
	RelationshipStatusSuperseded = "superseded"

	KnowledgeVerificationNotReviewed = "not_reviewed"
	KnowledgeVerificationPending     = "pending_review"
	KnowledgeVerificationApproved    = "approved"
	KnowledgeVerificationRejected    = "rejected"

	KnowledgeOriginAISuggestion    = "ai_suggestion"
	KnowledgeOriginHumanCorrection = "human_correction"
	KnowledgeOriginManualEntry     = "manual_entry"
	KnowledgeOriginSystemMigration = "system_migration"

	ResolutionMethodExactIdentifier = "exact_identifier"
	ResolutionMethodNormalizedName  = "normalized_name"
	ResolutionMethodAlias           = "alias"
	ResolutionMethodAttribute       = "attribute"
	ResolutionMethodContext         = "context"
	ResolutionMethodSimilarity      = "similarity"

	ResolutionCandidatePending    = "pending"
	ResolutionCandidateAccepted   = "accepted"
	ResolutionCandidateRejected   = "rejected"
	ResolutionCandidateDeferred   = "deferred"
	ResolutionCandidateSuperseded = "superseded"

	MergeSuggestionPending  = "pending"
	MergeSuggestionApproved = "approved"
	MergeSuggestionRejected = "rejected"
	MergeSuggestionApplied  = "applied"
	MergeSuggestionReversed = "reversed"

	KnowledgeTargetEntity       = "entity"
	KnowledgeTargetRelationship = "relationship"
)

// KnowledgeEvidence is a source-grounded reference. PageNumber is 1-based.
type KnowledgeEvidence struct {
	ID                 string         `bson:"id,omitempty" json:"id,omitempty"`
	EvidenceType       string         `bson:"evidenceType,omitempty" json:"evidenceType,omitempty"`
	SourceDocumentID   bson.ObjectID  `bson:"sourceDocumentId" json:"sourceDocumentId"`
	ExtractionResultID *bson.ObjectID `bson:"extractionResultId,omitempty" json:"extractionResultId,omitempty"`
	PageNumber         *int           `bson:"pageNumber,omitempty" json:"pageNumber,omitempty"`
	Text               string         `bson:"text,omitempty" json:"text,omitempty"`
	FieldPath          string         `bson:"fieldPath,omitempty" json:"fieldPath,omitempty"`
	ChunkID            string         `bson:"chunkId,omitempty" json:"chunkId,omitempty"`
	BoundingBox        *BoundingBox   `bson:"boundingBox,omitempty" json:"boundingBox,omitempty"`
	Confidence         *float64       `bson:"confidence,omitempty" json:"confidence,omitempty"`
	RecordedAt         time.Time      `bson:"recordedAt" json:"recordedAt"`
}

// KnowledgeProvenance is append-oriented: corrections add provenance instead
// of erasing the origin of earlier assertions.
type KnowledgeProvenance struct {
	Origin             string         `bson:"origin" json:"origin"`
	SourceService      string         `bson:"sourceService,omitempty" json:"sourceService,omitempty"`
	SourceDocumentID   *bson.ObjectID `bson:"sourceDocumentId,omitempty" json:"sourceDocumentId,omitempty"`
	ExtractionResultID *bson.ObjectID `bson:"extractionResultId,omitempty" json:"extractionResultId,omitempty"`
	JobID              *bson.ObjectID `bson:"jobId,omitempty" json:"jobId,omitempty"`
	ModelVersion       string         `bson:"modelVersion,omitempty" json:"modelVersion,omitempty"`
	PromptVersion      string         `bson:"promptVersion,omitempty" json:"promptVersion,omitempty"`
	SchemaVersion      string         `bson:"schemaVersion,omitempty" json:"schemaVersion,omitempty"`
	Actor              string         `bson:"actor,omitempty" json:"actor,omitempty"`
	Reason             string         `bson:"reason,omitempty" json:"reason,omitempty"`
	RecordedAt         time.Time      `bson:"recordedAt" json:"recordedAt"`
}

type KnowledgeVerification struct {
	Status          string     `bson:"status" json:"status"`
	VerifiedAt      *time.Time `bson:"verifiedAt,omitempty" json:"verifiedAt,omitempty"`
	VerifiedBy      string     `bson:"verifiedBy,omitempty" json:"verifiedBy,omitempty"`
	RejectionReason string     `bson:"rejectionReason,omitempty" json:"rejectionReason,omitempty"`
}

// -----------------------------------------------------------------------------
// Entities
// -----------------------------------------------------------------------------

type Entity struct {
	ID            bson.ObjectID `bson:"_id,omitempty" json:"id"`
	EntityType    string        `bson:"entityType" json:"entityType"`
	CanonicalName string        `bson:"canonicalName" json:"canonicalName"`
	Aliases       []string      `bson:"aliases" json:"aliases"`

	// Normalized values are maintained by the knowledge service for lookup.
	NormalizedName    string   `bson:"normalizedName,omitempty" json:"normalizedName,omitempty"`
	NormalizedAliases []string `bson:"normalizedAliases,omitempty" json:"normalizedAliases,omitempty"`

	Attributes          bson.M                `bson:"attributes,omitempty" json:"attributes,omitempty"`
	SourceDocumentIDs   []bson.ObjectID       `bson:"sourceDocumentIds,omitempty" json:"sourceDocumentIds,omitempty"`
	ExtractionResultIDs []bson.ObjectID       `bson:"extractionResultIds,omitempty" json:"extractionResultIds,omitempty"`
	Evidence            []KnowledgeEvidence   `bson:"evidence,omitempty" json:"evidence,omitempty"`
	Provenance          []KnowledgeProvenance `bson:"provenance,omitempty" json:"provenance,omitempty"`

	Status       string                `bson:"status" json:"status"`
	Verification KnowledgeVerification `bson:"verification,omitempty" json:"verification,omitempty"`
	// Merged entities remain stored as redirects/history; they are not deleted.
	MergedIntoID *bson.ObjectID `bson:"mergedIntoId,omitempty" json:"mergedIntoId,omitempty"`
	Version      int64          `bson:"version,omitempty" json:"version,omitempty"`

	CreatedAt time.Time `bson:"createdAt" json:"createdAt"`
	UpdatedAt time.Time `bson:"updatedAt" json:"updatedAt"`
}

// -----------------------------------------------------------------------------
// Relationships
// -----------------------------------------------------------------------------

type Relationship struct {
	ID               bson.ObjectID `bson:"_id,omitempty" json:"id"`
	FromEntityID     bson.ObjectID `bson:"fromEntityId" json:"fromEntityId"`
	ToEntityID       bson.ObjectID `bson:"toEntityId" json:"toEntityId"`
	RelationshipType string        `bson:"relationshipType" json:"relationshipType"`
	// Endpoints remain authoritative; Direction describes their semantics.
	Direction  string `bson:"direction,omitempty" json:"direction,omitempty"`
	Attributes bson.M `bson:"attributes,omitempty" json:"attributes,omitempty"`
	Status     string `bson:"status" json:"status"`

	SourceDocumentIDs   []bson.ObjectID `bson:"sourceDocumentIds" json:"sourceDocumentIds"`
	ExtractionResultIDs []bson.ObjectID `bson:"extractionResultIds,omitempty" json:"extractionResultIds,omitempty"`
	// Evidence preserves the legacy BSON document representation. New structured
	// source references are stored separately in EvidenceRefs.
	Evidence     bson.M                `bson:"evidence,omitempty" json:"evidence,omitempty"`
	EvidenceRefs []KnowledgeEvidence   `bson:"evidenceRefs,omitempty" json:"evidenceRefs,omitempty"`
	Provenance   []KnowledgeProvenance `bson:"provenance,omitempty" json:"provenance,omitempty"`
	Verification KnowledgeVerification `bson:"verification,omitempty" json:"verification,omitempty"`

	CreatedAt     time.Time  `bson:"createdAt" json:"createdAt"`
	UpdatedAt     time.Time  `bson:"updatedAt" json:"updatedAt"`
	DeactivatedAt *time.Time `bson:"deactivatedAt,omitempty" json:"deactivatedAt,omitempty"`
	Version       int64      `bson:"version,omitempty" json:"version,omitempty"`
}

// -----------------------------------------------------------------------------
// Entity resolution
// -----------------------------------------------------------------------------

type EntityResolutionSignal struct {
	Method       string  `bson:"method" json:"method"`
	MatchedValue string  `bson:"matchedValue,omitempty" json:"matchedValue,omitempty"`
	Score        float64 `bson:"score" json:"score"`
	Explanation  string  `bson:"explanation,omitempty" json:"explanation,omitempty"`
}

// A candidate ranks a possible identity match; it never merges entities itself.
type EntityResolutionCandidate struct {
	ID             bson.ObjectID            `bson:"_id,omitempty" json:"id"`
	EntityAID      bson.ObjectID            `bson:"entityAId" json:"entityAId"`
	EntityBID      bson.ObjectID            `bson:"entityBId" json:"entityBId"`
	Score          float64                  `bson:"score" json:"score"`
	Signals        []EntityResolutionSignal `bson:"signals,omitempty" json:"signals,omitempty"`
	Evidence       []KnowledgeEvidence      `bson:"evidence,omitempty" json:"evidence,omitempty"`
	Status         string                   `bson:"status" json:"status"`
	DecisionReason string                   `bson:"decisionReason,omitempty" json:"decisionReason,omitempty"`
	DecidedAt      *time.Time               `bson:"decidedAt,omitempty" json:"decidedAt,omitempty"`
	DecidedBy      string                   `bson:"decidedBy,omitempty" json:"decidedBy,omitempty"`
	CreatedAt      time.Time                `bson:"createdAt" json:"createdAt"`
	UpdatedAt      time.Time                `bson:"updatedAt" json:"updatedAt"`
}

// -----------------------------------------------------------------------------
// Entity merge suggestions and records
// -----------------------------------------------------------------------------

type EntityMergeSuggestion struct {
	ID           bson.ObjectID `bson:"_id,omitempty" json:"id"`
	EntityAID    bson.ObjectID `bson:"entityAId" json:"entityAId"`
	EntityBID    bson.ObjectID `bson:"entityBId" json:"entityBId"`
	EvidenceHash string        `bson:"evidenceHash" json:"evidenceHash"`

	// Evidence is retained for legacy records; structured refs are preferred.
	Evidence        bson.M                   `bson:"evidence,omitempty" json:"evidence,omitempty"`
	EvidenceRefs    []KnowledgeEvidence      `bson:"evidenceRefs,omitempty" json:"evidenceRefs,omitempty"`
	MatchSignals    []EntityResolutionSignal `bson:"matchSignals,omitempty" json:"matchSignals,omitempty"`
	SimilarityScore *float64                 `bson:"similarityScore,omitempty" json:"similarityScore,omitempty"`

	Status         string         `bson:"status" json:"status"`
	DecisionReason string         `bson:"decisionReason,omitempty" json:"decisionReason,omitempty"`
	DecidedAt      *time.Time     `bson:"decidedAt,omitempty" json:"decidedAt,omitempty"`
	DecidedBy      string         `bson:"decidedBy,omitempty" json:"decidedBy,omitempty"`
	AppliedMergeID *bson.ObjectID `bson:"appliedMergeId,omitempty" json:"appliedMergeId,omitempty"`

	CreatedAt time.Time `bson:"createdAt" json:"createdAt"`
	UpdatedAt time.Time `bson:"updatedAt" json:"updatedAt"`
}

type EntityMergeRelationshipChange struct {
	RelationshipID       bson.ObjectID `bson:"relationshipId" json:"relationshipId"`
	PreviousFromEntityID bson.ObjectID `bson:"previousFromEntityId" json:"previousFromEntityId"`
	PreviousToEntityID   bson.ObjectID `bson:"previousToEntityId" json:"previousToEntityId"`
	MergedFromEntityID   bson.ObjectID `bson:"mergedFromEntityId" json:"mergedFromEntityId"`
	MergedToEntityID     bson.ObjectID `bson:"mergedToEntityId" json:"mergedToEntityId"`
}

// New merges should store pre-merge snapshots and endpoint changes to enable
// audited reversal. Snapshot fields remain optional for legacy records.
type EntityMergeRecord struct {
	ID                    bson.ObjectID                   `bson:"_id,omitempty" json:"id"`
	SurvivingEntityID     bson.ObjectID                   `bson:"survivingEntityId" json:"survivingEntityId"`
	AbsorbedEntityID      bson.ObjectID                   `bson:"absorbedEntityId" json:"absorbedEntityId"`
	SuggestionID          *bson.ObjectID                  `bson:"suggestionId,omitempty" json:"suggestionId,omitempty"`
	Reason                string                          `bson:"reason,omitempty" json:"reason,omitempty"`
	ApprovedBy            string                          `bson:"approvedBy,omitempty" json:"approvedBy,omitempty"`
	ApprovedAt            *time.Time                      `bson:"approvedAt,omitempty" json:"approvedAt,omitempty"`
	SurvivingEntityBefore *Entity                         `bson:"survivingEntityBefore,omitempty" json:"survivingEntityBefore,omitempty"`
	AbsorbedEntityBefore  *Entity                         `bson:"absorbedEntityBefore,omitempty" json:"absorbedEntityBefore,omitempty"`
	RelationshipChanges   []EntityMergeRelationshipChange `bson:"relationshipChanges,omitempty" json:"relationshipChanges,omitempty"`
	ReversedAt            *time.Time                      `bson:"reversedAt,omitempty" json:"reversedAt,omitempty"`
	ReversedBy            string                          `bson:"reversedBy,omitempty" json:"reversedBy,omitempty"`
	ReversalReason        string                          `bson:"reversalReason,omitempty" json:"reversalReason,omitempty"`
	CreatedAt             time.Time                       `bson:"createdAt" json:"createdAt"`
}

// -----------------------------------------------------------------------------
// Append-only knowledge history
// -----------------------------------------------------------------------------

type KnowledgeHistoryEntry struct {
	ID         bson.ObjectID       `bson:"_id,omitempty" json:"id"`
	TargetType string              `bson:"targetType" json:"targetType"`
	TargetID   bson.ObjectID       `bson:"targetId" json:"targetId"`
	Action     string              `bson:"action" json:"action"`
	Before     bson.M              `bson:"before,omitempty" json:"before,omitempty"`
	After      bson.M              `bson:"after,omitempty" json:"after,omitempty"`
	Provenance KnowledgeProvenance `bson:"provenance" json:"provenance"`
	Reason     string              `bson:"reason,omitempty" json:"reason,omitempty"`
	CreatedAt  time.Time           `bson:"createdAt" json:"createdAt"`
}

// -----------------------------------------------------------------------------
// Audit logs
// -----------------------------------------------------------------------------

type AuditLog struct {
	ID bson.ObjectID `bson:"_id,omitempty" json:"id"`

	DocumentID *bson.ObjectID `bson:"documentId,omitempty" json:"documentId,omitempty"`

	Action string `bson:"action" json:"action"`

	TargetType string `bson:"targetType,omitempty" json:"targetType,omitempty"`

	TargetID string `bson:"targetId,omitempty" json:"targetId,omitempty"`

	Details bson.M `bson:"details,omitempty" json:"details,omitempty"`

	CreatedAt time.Time `bson:"createdAt" json:"createdAt"`
}

// -----------------------------------------------------------------------------
// Outbox events
// -----------------------------------------------------------------------------

type OutboxEvent struct {
	ID bson.ObjectID `bson:"_id,omitempty" json:"id"`

	EventType string `bson:"eventType" json:"eventType"`

	AggregateID string `bson:"aggregateId" json:"aggregateId"`

	Payload bson.M `bson:"payload" json:"payload"`

	Status string `bson:"status" json:"status"`

	Attempts int `bson:"attempts" json:"attempts"`

	ScheduledAt   *time.Time `bson:"scheduledAt,omitempty" json:"scheduledAt,omitempty"`
	NextAttemptAt *time.Time `bson:"nextAttemptAt,omitempty" json:"nextAttemptAt,omitempty"`

	LockedAt       *time.Time `bson:"lockedAt,omitempty" json:"lockedAt,omitempty"`
	LeaseExpiresAt *time.Time `bson:"leaseExpiresAt,omitempty" json:"leaseExpiresAt,omitempty"`

	LeaseToken string `bson:"leaseToken,omitempty" json:"-"`

	CreatedAt   time.Time  `bson:"createdAt" json:"createdAt"`
	PublishedAt *time.Time `bson:"publishedAt,omitempty" json:"publishedAt,omitempty"`
}

// -----------------------------------------------------------------------------
// Inbox events
// -----------------------------------------------------------------------------

type InboxEvent struct {
	ID bson.ObjectID `bson:"_id,omitempty" json:"id"`

	EventID   string `bson:"eventId" json:"eventId"`
	EventType string `bson:"eventType" json:"eventType"`

	Source string `bson:"source" json:"source"`

	Status string `bson:"status" json:"status"`

	ReceivedAt  time.Time  `bson:"receivedAt" json:"receivedAt"`
	ProcessedAt *time.Time `bson:"processedAt,omitempty" json:"processedAt,omitempty"`
}

// -----------------------------------------------------------------------------
// Application settings
// -----------------------------------------------------------------------------

type AppSettings struct {
	ID bson.ObjectID `bson:"_id,omitempty" json:"id"`

	MaxFileSizeMB int `bson:"maxFileSizeMb" json:"maxFileSizeMb"`
	MaxPages      int `bson:"maxPages" json:"maxPages"`

	UpdatedAt time.Time `bson:"updatedAt" json:"updatedAt"`
}
