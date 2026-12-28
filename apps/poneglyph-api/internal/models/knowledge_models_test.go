package models

import (
	"reflect"
	"sort"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func normalizeBSONValue(value any) any {
	switch v := value.(type) {
	case bson.D:
		normalized := make(bson.D, len(v))

		for i, element := range v {
			normalized[i] = bson.E{
				Key:   element.Key,
				Value: normalizeBSONValue(element.Value),
			}
		}

		// BSON document field order should not affect this
		// round-trip test's semantic comparison.
		sort.Slice(normalized, func(i, j int) bool {
			return normalized[i].Key < normalized[j].Key
		})

		return normalized

	case bson.M:
		normalized := make(bson.M, len(v))

		for key, element := range v {
			normalized[key] = normalizeBSONValue(element)
		}

		return normalized

	case bson.A:
		normalized := make(bson.A, len(v))

		for i, element := range v {
			normalized[i] = normalizeBSONValue(element)
		}

		return normalized

	default:
		return value
	}
}

func assertBSONRoundTrip[T any](t *testing.T, input T) {
	t.Helper()

	originalBSON, err := bson.Marshal(input)
	if err != nil {
		t.Fatalf("marshal original BSON: %v", err)
	}

	var output T
	if err := bson.Unmarshal(originalBSON, &output); err != nil {
		t.Fatalf("unmarshal BSON: %v", err)
	}

	roundTripBSON, err := bson.Marshal(output)
	if err != nil {
		t.Fatalf("marshal round-trip BSON: %v", err)
	}

	var originalDocument bson.M
	if err := bson.Unmarshal(originalBSON, &originalDocument); err != nil {
		t.Fatalf("decode original BSON document: %v", err)
	}

	var roundTripDocument bson.M
	if err := bson.Unmarshal(roundTripBSON, &roundTripDocument); err != nil {
		t.Fatalf("decode round-trip BSON document: %v", err)
	}

	normalizedOriginal := normalizeBSONValue(originalDocument)
	normalizedRoundTrip := normalizeBSONValue(roundTripDocument)

	if !reflect.DeepEqual(normalizedOriginal, normalizedRoundTrip) {
		t.Fatalf(
			"BSON round trip mismatch:\noriginal: %#v\nround-trip: %#v",
			originalDocument,
			roundTripDocument,
		)
	}
}

func TestEntityBSONRoundTrip(t *testing.T) {
	now := time.Now().UTC()
	documentID := bson.NewObjectID()
	extractionID := bson.NewObjectID()
	verifiedAt := now
	page := 2
	confidence := 0.98

	entity := Entity{
		ID:                  bson.NewObjectID(),
		EntityType:          "company",
		CanonicalName:       "Example Corporation",
		Aliases:             []string{"Example Corp", "Example"},
		NormalizedName:      "example corporation",
		NormalizedAliases:   []string{"example corp", "example"},
		Attributes:          bson.M{"registrationNumber": "REG-123"},
		SourceDocumentIDs:   []bson.ObjectID{documentID},
		ExtractionResultIDs: []bson.ObjectID{extractionID},
		Evidence: []KnowledgeEvidence{
			{
				ID:                 "evidence-1",
				EvidenceType:       "document_text",
				SourceDocumentID:   documentID,
				ExtractionResultID: &extractionID,
				PageNumber:         &page,
				Text:               "Example Corporation",
				FieldPath:          "company.name",
				Confidence:         &confidence,
				RecordedAt:         now,
			},
		},
		Provenance: []KnowledgeProvenance{
			{
				Origin:        KnowledgeOriginAISuggestion,
				SourceService: "great-sage",
				ModelVersion:  "model-v1",
				PromptVersion: "prompt-v1",
				RecordedAt:    now,
			},
		},
		Status: EntityStatusActive,
		Verification: KnowledgeVerification{
			Status:     KnowledgeVerificationApproved,
			VerifiedAt: &verifiedAt,
			VerifiedBy: "human",
		},
		Version:   1,
		CreatedAt: now,
		UpdatedAt: now,
	}

	assertBSONRoundTrip(t, entity)
}

func TestRelationshipPreservesLegacyEvidence(t *testing.T) {
	now := time.Now().UTC()
	documentID := bson.NewObjectID()
	extractionID := bson.NewObjectID()
	page := 3
	confidence := 0.91

	legacyEvidence := bson.M{
		"source": "legacy-extraction",
		"page":   int32(3),
		"text":   "Previously stored evidence",
	}

	relationship := Relationship{
		ID:               bson.NewObjectID(),
		FromEntityID:     bson.NewObjectID(),
		ToEntityID:       bson.NewObjectID(),
		RelationshipType: "works_for",
		Direction:        "directed",
		Attributes:       bson.M{"role": "Director"},
		Status:           RelationshipStatusActive,
		SourceDocumentIDs: []bson.ObjectID{
			documentID,
		},
		ExtractionResultIDs: []bson.ObjectID{
			extractionID,
		},
		Evidence: legacyEvidence,
		EvidenceRefs: []KnowledgeEvidence{
			{
				ID:                 "structured-evidence-1",
				EvidenceType:       "document_text",
				SourceDocumentID:   documentID,
				ExtractionResultID: &extractionID,
				PageNumber:         &page,
				Text:               "John works for Example Corporation",
				Confidence:         &confidence,
				RecordedAt:         now,
			},
		},
		Provenance: []KnowledgeProvenance{
			{
				Origin:     KnowledgeOriginHumanCorrection,
				Actor:      "human",
				Reason:     "Verified against source document",
				RecordedAt: now,
			},
		},
		Verification: KnowledgeVerification{
			Status: KnowledgeVerificationApproved,
		},
		CreatedAt: now,
		UpdatedAt: now,
		Version:   2,
	}

	assertBSONRoundTrip(t, relationship)

	data, err := bson.Marshal(relationship)
	if err != nil {
		t.Fatalf("marshal relationship: %v", err)
	}

	var raw bson.Raw
	if err := bson.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal raw relationship: %v", err)
	}

	legacyEvidenceElement := raw.Lookup("evidence")
	if legacyEvidenceElement.Type != 0x03 {
		t.Fatalf(
			"legacy evidence must remain a BSON document; got BSON type %v",
			legacyEvidenceElement.Type,
		)
	}

	evidenceRefsElement := raw.Lookup("evidenceRefs")
	if evidenceRefsElement.Type != 0x04 {
		t.Fatalf(
			"structured evidenceRefs must be stored separately; got BSON type %v",
			evidenceRefsElement.Type,
		)
	}
}

func TestEntityResolutionCandidateBSONRoundTrip(t *testing.T) {
	now := time.Now().UTC()

	candidate := EntityResolutionCandidate{
		ID:        bson.NewObjectID(),
		EntityAID: bson.NewObjectID(),
		EntityBID: bson.NewObjectID(),
		Score:     0.94,
		Signals: []EntityResolutionSignal{
			{
				Method:       ResolutionMethodNormalizedName,
				MatchedValue: "example corporation",
				Score:        0.98,
				Explanation:  "Normalized names match",
			},
			{
				Method:      ResolutionMethodAttribute,
				Score:       0.85,
				Explanation: "Registration number matches",
			},
		},
		Status:    ResolutionCandidatePending,
		CreatedAt: now,
		UpdatedAt: now,
	}

	assertBSONRoundTrip(t, candidate)
}

func TestEntityMergeSuggestionBSONRoundTrip(t *testing.T) {
	now := time.Now().UTC()
	score := 0.92
	mergeID := bson.NewObjectID()
	decidedAt := now

	suggestion := EntityMergeSuggestion{
		ID:           bson.NewObjectID(),
		EntityAID:    bson.NewObjectID(),
		EntityBID:    bson.NewObjectID(),
		EvidenceHash: "evidence-hash",
		Evidence: bson.M{
			"legacy": true,
		},
		MatchSignals: []EntityResolutionSignal{
			{
				Method: ResolutionMethodExactIdentifier,
				Score:  1,
			},
		},
		SimilarityScore: &score,
		Status:          MergeSuggestionApplied,
		DecisionReason:  "Human-approved merge",
		DecidedAt:       &decidedAt,
		DecidedBy:       "human",
		AppliedMergeID:  &mergeID,
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	assertBSONRoundTrip(t, suggestion)
}

func TestEntityMergeRecordBSONRoundTrip(t *testing.T) {
	now := time.Now().UTC()
	approvedAt := now
	reversedAt := now

	surviving := &Entity{
		ID:            bson.NewObjectID(),
		EntityType:    "company",
		CanonicalName: "Example Corporation",
		Status:        EntityStatusActive,
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	absorbed := &Entity{
		ID:            bson.NewObjectID(),
		EntityType:    "company",
		CanonicalName: "Example Corp",
		Status:        EntityStatusActive,
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	record := EntityMergeRecord{
		ID:                    bson.NewObjectID(),
		SurvivingEntityID:     surviving.ID,
		AbsorbedEntityID:      absorbed.ID,
		Reason:                "Confirmed same registration number",
		ApprovedBy:            "human",
		ApprovedAt:            &approvedAt,
		SurvivingEntityBefore: surviving,
		AbsorbedEntityBefore:  absorbed,
		RelationshipChanges: []EntityMergeRelationshipChange{
			{
				RelationshipID:       bson.NewObjectID(),
				PreviousFromEntityID: absorbed.ID,
				PreviousToEntityID:   surviving.ID,
				MergedFromEntityID:   surviving.ID,
				MergedToEntityID:     surviving.ID,
			},
		},
		ReversedAt:     &reversedAt,
		ReversedBy:     "human",
		ReversalReason: "Reversal test",
		CreatedAt:      now,
	}

	assertBSONRoundTrip(t, record)
}

func TestKnowledgeHistoryEntryBSONRoundTrip(t *testing.T) {
	now := time.Now().UTC()

	entry := KnowledgeHistoryEntry{
		ID:         bson.NewObjectID(),
		TargetType: KnowledgeTargetEntity,
		TargetID:   bson.NewObjectID(),
		Action:     "entity_updated",
		Before: bson.M{
			"canonicalName": "Old Name",
		},
		After: bson.M{
			"canonicalName": "New Name",
		},
		Provenance: KnowledgeProvenance{
			Origin:     KnowledgeOriginHumanCorrection,
			Actor:      "human",
			Reason:     "Corrected spelling",
			RecordedAt: now,
		},
		Reason:    "Correction",
		CreatedAt: now,
	}

	assertBSONRoundTrip(t, entry)
}
