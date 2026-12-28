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

type CreateEntityInput struct {
	EntityType          string
	CanonicalName       string
	Aliases             []string
	Attributes          bson.M
	SourceDocumentIDs   []bson.ObjectID
	ExtractionResultIDs []bson.ObjectID
	Evidence            []models.KnowledgeEvidence
	Provenance          models.KnowledgeProvenance
	VerificationStatus  string
}

type UpdateEntityInput struct {
	ExpectedVersion    int64
	CanonicalName      *string
	AttributesSet      bson.M
	AttributesUnset    []string
	VerificationStatus *string
	VerifiedBy         string
	RejectionReason    string
	Provenance         models.KnowledgeProvenance
	Reason             string
}

type CreateEntityResult struct {
	Entity               *models.Entity
	CandidateEntityIDs   []bson.ObjectID
	PossibleDuplicateHit bool
}

type DocumentLookup interface {
	FindByID(ctx context.Context, id bson.ObjectID) (*models.Document, error)
}

type EntityService struct {
	repo      *repository.EntityRepository
	history   *repository.KnowledgeHistoryRepository
	documents DocumentLookup
}

func NewEntityService(
	repo *repository.EntityRepository,
	history *repository.KnowledgeHistoryRepository,
	documents DocumentLookup,
) *EntityService {
	return &EntityService{
		repo:      repo,
		history:   history,
		documents: documents,
	}
}

func (s *EntityService) CreateEntity(ctx context.Context, in CreateEntityInput) (*CreateEntityResult, error) {
	entityType := strings.ToLower(strings.TrimSpace(in.EntityType))
	if err := ValidateEntityType(entityType); err != nil {
		return nil, err
	}
	if err := ValidateCanonicalName(in.CanonicalName); err != nil {
		return nil, err
	}
	if err := ValidateEntityAttributes(entityType, in.Attributes); err != nil {
		return nil, err
	}
	if err := ValidateEvidenceRefs(in.Evidence); err != nil {
		return nil, err
	}
	if err := s.validateSourceDocuments(ctx, in.SourceDocumentIDs); err != nil {
		return nil, err
	}

	verificationStatus := in.VerificationStatus
	if verificationStatus == "" {
		verificationStatus = models.KnowledgeVerificationNotReviewed
	}
	if err := ValidateVerificationStatus(verificationStatus); err != nil {
		return nil, err
	}

	cleanAliases, normAliases := NormalizeAliases(in.Aliases)
	normName := NormalizeEntityName(in.CanonicalName)

	now := time.Now().UTC()
	prov := in.Provenance
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginManualEntry
	}
	if prov.RecordedAt.IsZero() {
		prov.RecordedAt = now
	}

	attrs := cloneBsonM(in.Attributes)
	entity := &models.Entity{
		ID:                  bson.NewObjectID(),
		EntityType:          entityType,
		CanonicalName:       strings.TrimSpace(in.CanonicalName),
		Aliases:             cleanAliases,
		NormalizedName:      normName,
		NormalizedAliases:   normAliases,
		Attributes:          attrs,
		SourceDocumentIDs:   dedupeObjectIDs(in.SourceDocumentIDs),
		ExtractionResultIDs: dedupeObjectIDs(in.ExtractionResultIDs),
		Evidence:            in.Evidence,
		Provenance:          []models.KnowledgeProvenance{prov},
		Status:              models.EntityStatusActive,
		Verification: models.KnowledgeVerification{
			Status: verificationStatus,
		},
		Version:   1,
		CreatedAt: now,
		UpdatedAt: now,
	}

	historyEntry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   entity.ID,
		Action:     repository.KnowledgeActionEntityCreated,
		After:      entitySnapshot(entity),
		Provenance: prov,
		Reason:     prov.Reason,
		CreatedAt:  now,
	}

	// Duplicate pre-check: surface matches without auto-merging.
	matches, err := s.repo.FindByNormalizedName(ctx, entityType, normName)
	if err != nil {
		return nil, err
	}
	var candidateIDs []bson.ObjectID
	for _, m := range matches {
		if m.Status != models.EntityStatusMerged {
			candidateIDs = append(candidateIDs, m.ID)
		}
	}

	if err := s.repo.CreateWithHistory(ctx, entity, historyEntry); err != nil {
		return nil, err
	}

	return &CreateEntityResult{
		Entity:               entity,
		CandidateEntityIDs:   candidateIDs,
		PossibleDuplicateHit: len(candidateIDs) > 0,
	}, nil
}

func (s *EntityService) GetEntity(ctx context.Context, id bson.ObjectID) (*models.Entity, error) {
	return s.repo.GetByID(ctx, id)
}

func (s *EntityService) UpdateEntity(ctx context.Context, id bson.ObjectID, in UpdateEntityInput) (*models.Entity, error) {
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if current.Status == models.EntityStatusMerged {
		return nil, fmt.Errorf("%w: cannot update merged entity", ErrInvalidStatusTransition)
	}
	if err := ValidateEntityAttributes(current.EntityType, in.AttributesSet); err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	setFields := bson.M{}
	unsetFields := bson.M{}
	action := repository.KnowledgeActionEntityUpdated

	if in.CanonicalName != nil {
		if err := ValidateCanonicalName(*in.CanonicalName); err != nil {
			return nil, err
		}
		trimmed := strings.TrimSpace(*in.CanonicalName)
		setFields["canonicalName"] = trimmed
		setFields["normalizedName"] = NormalizeEntityName(trimmed)
	}

	attrs := cloneBsonM(current.Attributes)
	for k, v := range in.AttributesSet {
		attrs[k] = v
		setFields["attributes."+k] = v
		if action == repository.KnowledgeActionEntityUpdated {
			action = repository.KnowledgeActionAttributeUpdated
		}
	}
	for _, k := range in.AttributesUnset {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		delete(attrs, key)
		unsetFields["attributes."+key] = ""
		action = repository.KnowledgeActionAttributeRemoved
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

	beforeSnap := entitySnapshot(current)
	afterSnap := cloneBsonM(beforeSnap)
	if name, ok := setFields["canonicalName"].(string); ok {
		afterSnap["canonicalName"] = name
	}
	afterSnap["attributes"] = attrs

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   id,
		Action:     action,
		Before:     beforeSnap,
		After:      afterSnap,
		Provenance: prov,
		Reason:     in.Reason,
		CreatedAt:  now,
	}

	return s.repo.UpdateWithVersion(ctx, id, in.ExpectedVersion, setFields, unsetFields, bson.M{"provenance": prov}, nil, entry)
}

func (s *EntityService) AddAlias(ctx context.Context, id bson.ObjectID, expectedVersion int64, alias string, prov models.KnowledgeProvenance) (*models.Entity, error) {
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	clean, norm := NormalizeAliases([]string{alias})
	if len(clean) == 0 {
		return nil, fmt.Errorf("alias cannot be empty")
	}

	now := time.Now().UTC()
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginManualEntry
	}
	prov.RecordedAt = now

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   id,
		Action:     repository.KnowledgeActionAliasAdded,
		Before:     bson.M{"aliases": current.Aliases},
		After:      bson.M{"aliasAdded": clean[0]},
		Provenance: prov,
		CreatedAt:  now,
	}

	push := bson.M{
		"aliases":           clean[0],
		"normalizedAliases": norm[0],
		"provenance":        prov,
	}
	return s.repo.UpdateWithVersion(ctx, id, expectedVersion, bson.M{}, nil, push, nil, entry)
}

func (s *EntityService) RemoveAlias(ctx context.Context, id bson.ObjectID, expectedVersion int64, alias string, prov models.KnowledgeProvenance) (*models.Entity, error) {
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	targetNorm := NormalizeEntityName(alias)
	if targetNorm == "" {
		return nil, fmt.Errorf("alias cannot be empty")
	}

	now := time.Now().UTC()
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginManualEntry
	}
	prov.RecordedAt = now

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   id,
		Action:     repository.KnowledgeActionAliasRemoved,
		Before:     bson.M{"aliases": current.Aliases},
		After:      bson.M{"aliasRemoved": alias},
		Provenance: prov,
		CreatedAt:  now,
	}

	pull := bson.M{
		"aliases":           alias,
		"normalizedAliases": targetNorm,
	}
	return s.repo.UpdateWithVersion(ctx, id, expectedVersion, bson.M{}, nil, bson.M{"provenance": prov}, pull, entry)
}

func (s *EntityService) ArchiveEntity(ctx context.Context, id bson.ObjectID, expectedVersion int64, reason string, prov models.KnowledgeProvenance) (*models.Entity, error) {
	return s.transitionStatus(ctx, id, expectedVersion, models.EntityStatusArchived, repository.KnowledgeActionEntityArchived, reason, prov)
}

func (s *EntityService) RestoreEntity(ctx context.Context, id bson.ObjectID, expectedVersion int64, reason string, prov models.KnowledgeProvenance) (*models.Entity, error) {
	return s.transitionStatus(ctx, id, expectedVersion, models.EntityStatusActive, repository.KnowledgeActionEntityRestored, reason, prov)
}

func (s *EntityService) transitionStatus(
	ctx context.Context,
	id bson.ObjectID,
	expectedVersion int64,
	nextStatus string,
	action string,
	reason string,
	prov models.KnowledgeProvenance,
) (*models.Entity, error) {
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := ValidateEntityStatusTransition(current.Status, nextStatus); err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginManualEntry
	}
	prov.RecordedAt = now

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   id,
		Action:     action,
		Before:     bson.M{"status": current.Status},
		After:      bson.M{"status": nextStatus},
		Provenance: prov,
		Reason:     reason,
		CreatedAt:  now,
	}

	return s.repo.UpdateWithVersion(
		ctx,
		id,
		expectedVersion,
		bson.M{"status": nextStatus},
		nil,
		bson.M{"provenance": prov},
		nil,
		entry,
	)
}

func (s *EntityService) LinkSourceDocument(ctx context.Context, id bson.ObjectID, expectedVersion int64, docID bson.ObjectID, prov models.KnowledgeProvenance) (*models.Entity, error) {
	if err := s.validateSourceDocuments(ctx, []bson.ObjectID{docID}); err != nil {
		return nil, err
	}
	current, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	if prov.Origin == "" {
		prov.Origin = models.KnowledgeOriginManualEntry
	}
	prov.RecordedAt = now
	prov.SourceDocumentID = &docID

	entry := &models.KnowledgeHistoryEntry{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   id,
		Action:     repository.KnowledgeActionDocumentLinked,
		Before:     bson.M{"sourceDocumentIds": current.SourceDocumentIDs},
		After:      bson.M{"linkedDocumentId": docID},
		Provenance: prov,
		CreatedAt:  now,
	}

	push := bson.M{
		"sourceDocumentIds": docID,
		"provenance":        prov,
	}
	return s.repo.UpdateWithVersion(ctx, id, expectedVersion, bson.M{}, nil, push, nil, entry)
}

func (s *EntityService) validateSourceDocuments(ctx context.Context, docIDs []bson.ObjectID) error {
	if s.documents == nil || len(docIDs) == 0 {
		return nil
	}
	for _, id := range dedupeObjectIDs(docIDs) {
		if id.IsZero() {
			return fmt.Errorf("source document id cannot be zero")
		}
		doc, err := s.documents.FindByID(ctx, id)
		if err != nil {
			return fmt.Errorf("validate source document %s: %w", id.Hex(), err)
		}
		if doc == nil {
			return fmt.Errorf("source document %s not found", id.Hex())
		}
	}
	return nil
}

func dedupeObjectIDs(ids []bson.ObjectID) []bson.ObjectID {
	if len(ids) == 0 {
		return nil
	}
	out := make([]bson.ObjectID, 0, len(ids))
	seen := make(map[bson.ObjectID]struct{}, len(ids))
	for _, id := range ids {
		if id.IsZero() {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func cloneBsonM(m bson.M) bson.M {
	if len(m) == 0 {
		return bson.M{}
	}
	out := make(bson.M, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func entitySnapshot(e *models.Entity) bson.M {
	if e == nil {
		return nil
	}
	return bson.M{
		"entityType":        e.EntityType,
		"canonicalName":     e.CanonicalName,
		"normalizedName":    e.NormalizedName,
		"aliases":           e.Aliases,
		"normalizedAliases": e.NormalizedAliases,
		"attributes":        cloneBsonM(e.Attributes),
		"status":            e.Status,
		"verification":      e.Verification,
		"version":           e.Version,
	}
}

var _ = errors.New
