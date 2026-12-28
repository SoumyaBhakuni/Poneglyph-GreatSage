package knowledge

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
)

type AcceptMergeSuggestionInput struct {
	SuggestionID      bson.ObjectID
	SurvivingEntityID bson.ObjectID
	SourceVersion     int64
	CandidateVersion  int64
	Reason            string
	ApprovedBy        string
}

type MergeService struct {
	entities   *repository.EntityRepository
	resolution *repository.EntityResolutionRepository
	merges     *repository.EntityMergeRepository
}

func NewMergeService(
	entities *repository.EntityRepository,
	resolution *repository.EntityResolutionRepository,
	merges *repository.EntityMergeRepository,
) *MergeService {
	return &MergeService{
		entities:   entities,
		resolution: resolution,
		merges:     merges,
	}
}

func (s *MergeService) RejectSuggestion(
	ctx context.Context,
	suggestionID bson.ObjectID,
	reason string,
	decidedBy string,
) (*models.EntityMergeSuggestion, error) {
	return s.resolution.UpdateMergeSuggestionDecision(
		ctx,
		suggestionID,
		[]string{models.MergeSuggestionPending},
		models.MergeSuggestionRejected,
		reason,
		decidedBy,
		nil,
	)
}

func (s *MergeService) AcceptSuggestion(
	ctx context.Context,
	in AcceptMergeSuggestionInput,
) (*models.EntityMergeRecord, error) {
	suggestion, err := s.resolution.GetMergeSuggestionByID(ctx, in.SuggestionID)
	if err != nil {
		return nil, err
	}
	if suggestion.Status != models.MergeSuggestionPending && suggestion.Status != models.MergeSuggestionApproved {
		return nil, repository.ErrMergeSuggestionConflict
	}

	var absorbedID bson.ObjectID
	switch in.SurvivingEntityID {
	case suggestion.EntityAID:
		absorbedID = suggestion.EntityBID
	case suggestion.EntityBID:
		absorbedID = suggestion.EntityAID
	default:
		return nil, fmt.Errorf("survivingEntityId %s is not part of suggestion %s", in.SurvivingEntityID.Hex(), in.SuggestionID.Hex())
	}

	surviving, err := s.entities.GetByID(ctx, in.SurvivingEntityID)
	if err != nil {
		return nil, err
	}
	absorbed, err := s.entities.GetByID(ctx, absorbedID)
	if err != nil {
		return nil, err
	}

	if surviving.Version != in.SourceVersion || absorbed.Version != in.CandidateVersion {
		return nil, repository.ErrEntityVersionConflict
	}
	if surviving.Status == models.EntityStatusMerged || absorbed.Status == models.EntityStatusMerged {
		return nil, fmt.Errorf("%w: cannot merge an already merged entity", ErrInvalidStatusTransition)
	}

	combinedAliases := append(append([]string{}, surviving.Aliases...), absorbed.Aliases...)
	combinedAliases = append(combinedAliases, absorbed.CanonicalName)
	cleanAliases, normAliases := NormalizeAliases(combinedAliases)

	mergedAttrs := cloneBsonM(absorbed.Attributes)
	for k, v := range surviving.Attributes {
		mergedAttrs[k] = v
	}

	mergedDocs := dedupeObjectIDs(append(append([]bson.ObjectID{}, surviving.SourceDocumentIDs...), absorbed.SourceDocumentIDs...))
	mergedExts := dedupeObjectIDs(append(append([]bson.ObjectID{}, surviving.ExtractionResultIDs...), absorbed.ExtractionResultIDs...))

	now := time.Now().UTC()
	prov := models.KnowledgeProvenance{
		Origin:     models.KnowledgeOriginHumanCorrection,
		Actor:      in.ApprovedBy,
		Reason:     in.Reason,
		RecordedAt: now,
	}

	sugID := in.SuggestionID
	return s.merges.ExecuteMerge(
		ctx,
		&sugID,
		in.SurvivingEntityID,
		in.SourceVersion,
		absorbedID,
		in.CandidateVersion,
		cleanAliases,
		normAliases,
		mergedAttrs,
		mergedDocs,
		mergedExts,
		in.Reason,
		in.ApprovedBy,
		prov,
	)
}

func (s *MergeService) ReverseMerge(
	ctx context.Context,
	mergeID bson.ObjectID,
	reason string,
	reversedBy string,
) (*models.EntityMergeRecord, error) {
	prov := models.KnowledgeProvenance{
		Origin:     models.KnowledgeOriginHumanCorrection,
		Actor:      reversedBy,
		Reason:     reason,
		RecordedAt: time.Now().UTC(),
	}
	return s.merges.ReverseMerge(ctx, mergeID, reason, reversedBy, prov)
}
