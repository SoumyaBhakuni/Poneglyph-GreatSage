package knowledge

import (
	"errors"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
)

var (
	ErrInvalidEntityType       = errors.New("invalid entity type")
	ErrInvalidCanonicalName    = errors.New("canonical name is required")
	ErrInvalidStatusTransition = errors.New("invalid entity status transition")
	ErrInvalidVerification     = errors.New("invalid verification status")
	ErrInvalidEvidence         = errors.New("invalid knowledge evidence")
	ErrInvalidAttributeValue   = errors.New("invalid entity attribute")
)

var SupportedEntityTypes = map[string]struct{}{
	"person":            {},
	"company":           {},
	"organisation":      {},
	"organization":      {},
	"government_entity": {},
	"address":           {},
	"agreement":         {},
	"bill":              {},
	"other":             {},
}

func ValidateEntityType(entityType string) error {
	normalized := strings.ToLower(strings.TrimSpace(entityType))
	if _, ok := SupportedEntityTypes[normalized]; !ok {
		return fmt.Errorf("%w: %s", ErrInvalidEntityType, entityType)
	}
	return nil
}

func ValidateCanonicalName(name string) error {
	if strings.TrimSpace(name) == "" {
		return ErrInvalidCanonicalName
	}
	return nil
}

func ValidateVerificationStatus(status string) error {
	switch status {
	case "",
		models.KnowledgeVerificationNotReviewed,
		models.KnowledgeVerificationPending,
		models.KnowledgeVerificationApproved,
		models.KnowledgeVerificationRejected:
		return nil
	default:
		return fmt.Errorf("%w: %s", ErrInvalidVerification, status)
	}
}

func ValidateEntityStatusTransition(current string, next string) error {
	if current == next {
		return nil
	}
	switch current {
	case models.EntityStatusActive:
		return nil
	case models.EntityStatusArchived:
		return nil
	case models.EntityStatusMerged:
		return fmt.Errorf("%w: merged entity cannot transition to %s", ErrInvalidStatusTransition, next)
	default:
		return fmt.Errorf("%w: from %s to %s", ErrInvalidStatusTransition, current, next)
	}
}

func ValidateEvidenceRefs(refs []models.KnowledgeEvidence) error {
	for i, ref := range refs {
		if ref.SourceDocumentID.IsZero() {
			return fmt.Errorf("%w: evidence[%d] missing sourceDocumentId", ErrInvalidEvidence, i)
		}
		if ref.PageNumber != nil && *ref.PageNumber < 1 {
			return fmt.Errorf("%w: evidence[%d] pageNumber must be >= 1", ErrInvalidEvidence, i)
		}
	}
	return nil
}

func ValidateEntityAttributes(entityType string, attrs bson.M) error {
	if len(attrs) == 0 {
		return nil
	}
	if regNo, ok := attrs["registrationNumber"]; ok {
		s, ok := regNo.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return fmt.Errorf("%w: registrationNumber must be a non-empty string", ErrInvalidAttributeValue)
		}
	}
	_ = entityType
	return nil
}
