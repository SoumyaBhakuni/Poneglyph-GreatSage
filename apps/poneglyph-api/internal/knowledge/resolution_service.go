package knowledge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
)

type ResolutionService struct {
	entities *repository.EntityRepository
	repo     *repository.EntityResolutionRepository
}

func NewResolutionService(
	entities *repository.EntityRepository,
	repo *repository.EntityResolutionRepository,
) *ResolutionService {
	return &ResolutionService{
		entities: entities,
		repo:     repo,
	}
}

func (s *ResolutionService) DiscoverCandidatesForEntity(
	ctx context.Context,
	entityID bson.ObjectID,
) ([]models.EntityResolutionCandidate, error) {
	target, err := s.entities.GetByID(ctx, entityID)
	if err != nil {
		return nil, err
	}
	if target.Status == models.EntityStatusMerged {
		return []models.EntityResolutionCandidate{}, nil
	}

	seen := map[bson.ObjectID][]models.EntityResolutionSignal{}

	addSignal := func(other bson.ObjectID, sig models.EntityResolutionSignal) {
		if other == entityID {
			return
		}
		seen[other] = append(seen[other], sig)
	}

	for _, idField := range []string{"registrationNumber", "taxId", "pan", "passportNumber"} {
		if raw, ok := target.Attributes[idField]; ok {
			if val, ok := raw.(string); ok && strings.TrimSpace(val) != "" {
				matches, err := s.entities.FindByIdentifier(ctx, target.EntityType, idField, val)
				if err != nil {
					return nil, err
				}
				for _, m := range matches {
					if m.Status != models.EntityStatusMerged {
						addSignal(m.ID, models.EntityResolutionSignal{
							Method:       models.ResolutionMethodExactIdentifier,
							MatchedValue: val,
							Score:        0.95,
							Explanation:  fmt.Sprintf("matched attribute %s", idField),
						})
					}
				}
			}
		}
	}

	if target.NormalizedName != "" {
		matches, err := s.entities.FindByNormalizedName(ctx, target.EntityType, target.NormalizedName)
		if err != nil {
			return nil, err
		}
		for _, m := range matches {
			if m.Status != models.EntityStatusMerged {
				addSignal(m.ID, models.EntityResolutionSignal{
					Method:       models.ResolutionMethodNormalizedName,
					MatchedValue: target.NormalizedName,
					Score:        0.85,
					Explanation:  "normalized canonical name match",
				})
			}
		}
	}

	for _, alias := range target.NormalizedAliases {
		matches, err := s.entities.FindByAlias(ctx, target.EntityType, alias)
		if err != nil {
			return nil, err
		}
		for _, m := range matches {
			if m.Status != models.EntityStatusMerged {
				addSignal(m.ID, models.EntityResolutionSignal{
					Method:       models.ResolutionMethodAlias,
					MatchedValue: alias,
					Score:        0.75,
					Explanation:  "normalized alias match",
				})
			}
		}
	}

	out := make([]models.EntityResolutionCandidate, 0, len(seen))
	for otherID, signals := range seen {
		a, b := orderEntityPair(entityID, otherID)
		maxScore := 0.0
		for _, sig := range signals {
			if sig.Score > maxScore {
				maxScore = sig.Score
			}
		}
		cand, err := s.repo.UpsertCandidate(ctx, &models.EntityResolutionCandidate{
			EntityAID: a,
			EntityBID: b,
			Score:     maxScore,
			Signals:   signals,
			Evidence:  target.Evidence,
			Status:    models.ResolutionCandidatePending,
		})
		if err != nil {
			return nil, err
		}
		out = append(out, *cand)
	}
	return out, nil
}

func (s *ResolutionService) PromoteCandidateToSuggestion(
	ctx context.Context,
	candidateID bson.ObjectID,
	evidenceRefs []models.KnowledgeEvidence,
) (*models.EntityMergeSuggestion, error) {
	cand, err := s.repo.GetCandidateByID(ctx, candidateID)
	if err != nil {
		return nil, err
	}
	score := cand.Score
	suggestion := &models.EntityMergeSuggestion{
		EntityAID:       cand.EntityAID,
		EntityBID:       cand.EntityBID,
		EvidenceHash:    ComputePairEvidenceHash(cand.EntityAID, cand.EntityBID, evidenceRefs),
		EvidenceRefs:    evidenceRefs,
		MatchSignals:    cand.Signals,
		SimilarityScore: &score,
		Status:          models.MergeSuggestionPending,
	}
	if err := s.repo.CreateMergeSuggestion(ctx, suggestion); err != nil {
		return nil, err
	}
	return suggestion, nil
}

func (s *ResolutionService) DecideCandidate(
	ctx context.Context,
	candidateID bson.ObjectID,
	status string,
	reason string,
	decidedBy string,
) (*models.EntityResolutionCandidate, error) {
	switch status {
	case models.ResolutionCandidateAccepted,
		models.ResolutionCandidateRejected,
		models.ResolutionCandidateDeferred:
	default:
		return nil, fmt.Errorf("invalid candidate decision status: %s", status)
	}
	return s.repo.DecideCandidate(ctx, candidateID, status, reason, decidedBy)
}

func orderEntityPair(a, b bson.ObjectID) (bson.ObjectID, bson.ObjectID) {
	if a.Hex() <= b.Hex() {
		return a, b
	}
	return b, a
}

func ComputePairEvidenceHash(a, b bson.ObjectID, refs []models.KnowledgeEvidence) string {
	first, second := orderEntityPair(a, b)
	parts := make([]string, 0, len(refs)+2)
	parts = append(parts, first.Hex(), second.Hex())
	for _, ref := range refs {
		parts = append(parts, fmt.Sprintf("%s:%s:%d", ref.SourceDocumentID.Hex(), ref.FieldPath, ptrInt(ref.PageNumber)))
	}
	sort.Strings(parts[2:])
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(sum[:])
}

func ptrInt(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

var _ = time.Now
