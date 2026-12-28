package knowledge

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
)

var (
	ErrInvalidRelationshipType = errors.New("invalid relationship type")
	ErrSelfRelationship        = errors.New("relationship endpoints cannot be identical")
	ErrRelationshipEvidenceReq = errors.New("relationship requires source documents or manual provenance")
)

type CreateRelationshipInput struct {
	FromEntityID        bson.ObjectID
	ToEntityID          bson.ObjectID
	RelationshipType    string
	Direction           string
	Attributes          bson.M
	SourceDocumentIDs   []bson.ObjectID
	ExtractionResultIDs []bson.ObjectID
	Evidence            bson.M
	EvidenceRefs        []models.KnowledgeEvidence
	Provenance          models.KnowledgeProvenance
	VerificationStatus  string
	Locked              bool
}

type UpdateRelationshipInput struct {
	ExpectedVersion    int64
	AttributesSet      bson.M
	VerificationStatus *string
	VerifiedBy         string
	RejectionReason    string
	Locked             *bool
	AllowLockedWrite   bool
	Provenance         models.KnowledgeProvenance
	Reason             string
}

type RelationshipService struct {
	repo      *repository.RelationshipRepository
	entities  *repository.EntityRepository
	documents DocumentLookup
}

func NewRelationshipService(
	repo *repository.RelationshipRepository,
	entities *repository.EntityRepository,
	documents DocumentLookup,
) *RelationshipService {
	return &RelationshipService{
		repo:      repo,
		entities:  entities,
		documents: documents,
	}
}

func (s *RelationshipService) CreateRelationship(ctx context.Context, in CreateRelationshipInput) (*models.Relationship, error) {
	relType := strings.ToLower(strings.TrimSpace(in.RelationshipType))
	if relType == "" {
		return nil, ErrInvalidRelationshipType
	}
	if in.FromEntityID.IsZero() || in.ToEntityID.IsZero() {
		return nil, fmt.Errorf("fromEntityId and toEntityId are required")
	}
	if in.FromEntityID == in.ToEntityID {
		return nil, ErrSelfRelationship
	}
	if err := ValidateEvidenceRefs(in.EvidenceRefs); err != nil {
		return nil, err
	}

	docIDs := dedupeObjectIDs(in.SourceDocumentIDs)
	isManual := in.Provenance.Origin == models.KnowledgeOriginManualEntry || in.Provenance.Origin == models.KnowledgeOriginHumanCorrection
	if len(docIDs) == 0 && !isManual {
		return nil, ErrRelationshipEvidenceReq
	}

	if s.entities != nil {
		exists, err := s.entities.Exists(ctx, in.FromEntityID)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, fmt.Errorf("from entity: %w", repository.ErrEntityNotFound)
		}
		exists, err = s.entities.Exists(ctx, in.ToEntityID)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, fmt.Errorf("to entity: %w", repository.ErrEntityNotFound)
		}
	}

	if s.documents != nil {
		for _, id := range docIDs {
			doc, err := s.documents.FindByID(ctx, id)
			if err != nil {
				return nil, err
			}
			if doc == nil {
				return nil, fmt.Errorf("source document %s not found", id.Hex())
			}
		}
	}

	verStatus := in.VerificationStatus
	if verStatus == "" {
		verStatus = models.KnowledgeVerificationNotReviewed
	}
	if err := ValidateVerificationStatus(verStatus); err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	prov := in.Provenance
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginManualEntry
	}
	if prov.RecordedAt.IsZero() {
		prov.RecordedAt = now
	}

	attrs := cloneBsonM(in.Attributes)
	if in.Locked {
		attrs["locked"] = true
	}

	rel := &models.Relationship{
		ID:                  bson.NewObjectID(),
		FromEntityID:        in.FromEntityID,
		ToEntityID:          in.ToEntityID,
		RelationshipType:    relType,
		Direction:           strings.TrimSpace(in.Direction),
		Attributes:          attrs,
		Status:              models.RelationshipStatusActive,
		SourceDocumentIDs:   docIDs,
		ExtractionResultIDs: dedupeObjectIDs(in.ExtractionResultIDs),
		Evidence:            in.Evidence,
		EvidenceRefs:        in.EvidenceRefs,
		Provenance:          []models.KnowledgeProvenance{prov},
		Verification:        models.KnowledgeVerification{Status: verStatus},
		Version:             1,
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetRelationship,
		TargetID:   rel.ID,
		Action:     repository.KnowledgeActionRelationshipCreated,
		After: bson.M{
			"fromEntityId":     rel.FromEntityID,
			"toEntityId":       rel.ToEntityID,
			"relationshipType": rel.RelationshipType,
			"status":           rel.Status,
		},
		Provenance: prov,
		Reason:     prov.Reason,
		CreatedAt:  now,
	}

	if err := s.repo.CreateWithHistory(ctx, rel, entry); err != nil {
		return nil, err
	}
	return rel, nil
}

func (s *RelationshipService) UpdateRelationship(
	ctx context.Context,
	id bson.ObjectID,
	in UpdateRelationshipInput,
) (*models.Relationship, error) {
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if isRelationshipLocked(current) && !in.AllowLockedWrite {
		return nil, repository.ErrRelationshipLocked
	}

	now := time.Now().UTC()
	setFields := bson.M{}
	for k, v := range in.AttributesSet {
		setFields["attributes."+k] = v
	}
	if in.Locked != nil {
		setFields["attributes.locked"] = *in.Locked
	}
	if in.VerificationStatus != nil {
		if err := ValidateVerificationStatus(*in.VerificationStatus); err != nil {
			return nil, err
		}
		v := models.KnowledgeVerification{
			Status:          *in.VerificationStatus,
			VerifiedBy:      in.VerifiedBy,
			RejectionReason: in.RejectionReason,
		}
		if *in.VerificationStatus == models.KnowledgeVerificationApproved {
			v.VerifiedAt = &now
		}
		setFields["verification"] = v
	}

	prov := in.Provenance
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginHumanCorrection
	}
	if prov.RecordedAt.IsZero() {
		prov.RecordedAt = now
	}

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetRelationship,
		TargetID:   id,
		Action:     repository.KnowledgeActionRelationshipUpdated,
		Before:     bson.M{"attributes": current.Attributes, "verification": current.Verification},
		After:      setFields,
		Provenance: prov,
		Reason:     in.Reason,
		CreatedAt:  now,
	}

	return s.repo.UpdateWithVersion(ctx, id, in.ExpectedVersion, setFields, nil, bson.M{"provenance": prov}, entry)
}

func (s *RelationshipService) DeactivateRelationship(
	ctx context.Context,
	id bson.ObjectID,
	expectedVersion int64,
	reason string,
	allowLockedWrite bool,
	prov models.KnowledgeProvenance,
) (*models.Relationship, error) {
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if isRelationshipLocked(current) && !allowLockedWrite {
		return nil, repository.ErrRelationshipLocked
	}

	now := time.Now().UTC()
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginHumanCorrection
	}
	prov.RecordedAt = now

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetRelationship,
		TargetID:   id,
		Action:     repository.KnowledgeActionRelationshipDeactivated,
		Before:     bson.M{"status": current.Status},
		After:      bson.M{"status": models.RelationshipStatusInactive, "deactivatedAt": now},
		Provenance: prov,
		Reason:     reason,
		CreatedAt:  now,
	}

	return s.repo.UpdateWithVersion(
		ctx,
		id,
		expectedVersion,
		bson.M{
			"status":        models.RelationshipStatusInactive,
			"deactivatedAt": now,
		},
		nil,
		bson.M{"provenance": prov},
		entry,
	)
}

func isRelationshipLocked(rel *models.Relationship) bool {
	if rel == nil || rel.Attributes == nil {
		return false
	}
	locked, _ := rel.Attributes["locked"].(bool)
	return locked
}
