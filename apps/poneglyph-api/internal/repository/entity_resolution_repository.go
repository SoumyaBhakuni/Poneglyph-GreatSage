package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"poneglyph-api/internal/models"
)

var (
	ErrCandidateNotFound       = errors.New("resolution candidate not found")
	ErrMergeSuggestionNotFound = errors.New("merge suggestion not found")
	ErrMergeSuggestionConflict = errors.New("merge suggestion state conflict")
)

type EntityResolutionRepository struct {
	candidates  *mongo.Collection
	suggestions *mongo.Collection
}

func NewEntityResolutionRepository(db *mongo.Database) *EntityResolutionRepository {
	var candCol, suggCol *mongo.Collection
	if db != nil {
		candCol = db.Collection("entity_resolution_candidates")
		suggCol = db.Collection("entity_merge_suggestions")
	}
	return &EntityResolutionRepository{
		candidates:  candCol,
		suggestions: suggCol,
	}
}

func (r *EntityResolutionRepository) UpsertCandidate(
	ctx context.Context,
	candidate *models.EntityResolutionCandidate,
) (*models.EntityResolutionCandidate, error) {
	if candidate == nil {
		return nil, fmt.Errorf("candidate cannot be nil")
	}
	if r.candidates == nil {
		return nil, fmt.Errorf("candidate collection is not initialized")
	}

	now := time.Now().UTC()
	if candidate.ID.IsZero() {
		candidate.ID = bson.NewObjectID()
	}
	if candidate.CreatedAt.IsZero() {
		candidate.CreatedAt = now
	}
	candidate.UpdatedAt = now
	if candidate.Status == "" {
		candidate.Status = models.ResolutionCandidatePending
	}

	filter := bson.M{
		"entityAId": candidate.EntityAID,
		"entityBId": candidate.EntityBID,
		"status":    models.ResolutionCandidatePending,
	}
	update := bson.M{
		"$setOnInsert": bson.M{
			"_id":       candidate.ID,
			"createdAt": candidate.CreatedAt,
		},
		"$set": bson.M{
			"score":     candidate.Score,
			"signals":   candidate.Signals,
			"evidence":  candidate.Evidence,
			"updatedAt": now,
		},
	}

	var out models.EntityResolutionCandidate
	err := r.candidates.FindOneAndUpdate(
		ctx,
		filter,
		update,
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&out)
	if err != nil {
		return nil, fmt.Errorf("upsert resolution candidate: %w", err)
	}
	return &out, nil
}

func (r *EntityResolutionRepository) GetCandidateByID(
	ctx context.Context,
	id bson.ObjectID,
) (*models.EntityResolutionCandidate, error) {
	if r.candidates == nil {
		return nil, fmt.Errorf("candidate collection is not initialized")
	}
	var c models.EntityResolutionCandidate
	err := r.candidates.FindOne(ctx, bson.M{"_id": id}).Decode(&c)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrCandidateNotFound
		}
		return nil, fmt.Errorf("get candidate: %w", err)
	}
	return &c, nil
}

func (r *EntityResolutionRepository) ListCandidates(
	ctx context.Context,
	status string,
	skip int64,
	limit int64,
) ([]models.EntityResolutionCandidate, int64, error) {
	if r.candidates == nil {
		return nil, 0, fmt.Errorf("candidate collection is not initialized")
	}
	filter := bson.M{}
	if status != "" {
		filter["status"] = status
	}
	total, err := r.candidates.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, fmt.Errorf("count candidates: %w", err)
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "score", Value: -1}, {Key: "createdAt", Value: -1}}).
		SetSkip(skip).
		SetLimit(limit)

	cursor, err := r.candidates.Find(ctx, filter, opts)
	if err != nil {
		return nil, 0, fmt.Errorf("list candidates: %w", err)
	}
	defer cursor.Close(ctx)

	var out []models.EntityResolutionCandidate
	if err := cursor.All(ctx, &out); err != nil {
		return nil, 0, fmt.Errorf("decode candidates: %w", err)
	}
	if out == nil {
		out = []models.EntityResolutionCandidate{}
	}
	return out, total, nil
}

func (r *EntityResolutionRepository) DecideCandidate(
	ctx context.Context,
	id bson.ObjectID,
	status string,
	reason string,
	decidedBy string,
) (*models.EntityResolutionCandidate, error) {
	if r.candidates == nil {
		return nil, fmt.Errorf("candidate collection is not initialized")
	}
	now := time.Now().UTC()
	var out models.EntityResolutionCandidate
	err := r.candidates.FindOneAndUpdate(
		ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{
			"status":         status,
			"decisionReason": reason,
			"decidedBy":      decidedBy,
			"decidedAt":      now,
			"updatedAt":      now,
		}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&out)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrCandidateNotFound
		}
		return nil, fmt.Errorf("decide candidate: %w", err)
	}
	return &out, nil
}

func (r *EntityResolutionRepository) CreateMergeSuggestion(
	ctx context.Context,
	suggestion *models.EntityMergeSuggestion,
) error {
	if suggestion == nil {
		return fmt.Errorf("merge suggestion cannot be nil")
	}
	if r.suggestions == nil {
		return fmt.Errorf("merge suggestion collection is not initialized")
	}
	now := time.Now().UTC()
	if suggestion.ID.IsZero() {
		suggestion.ID = bson.NewObjectID()
	}
	if suggestion.CreatedAt.IsZero() {
		suggestion.CreatedAt = now
	}
	suggestion.UpdatedAt = now
	if suggestion.Status == "" {
		suggestion.Status = models.MergeSuggestionPending
	}
	if _, err := r.suggestions.InsertOne(ctx, suggestion); err != nil {
		return fmt.Errorf("insert merge suggestion: %w", err)
	}
	return nil
}

func (r *EntityResolutionRepository) GetMergeSuggestionByID(
	ctx context.Context,
	id bson.ObjectID,
) (*models.EntityMergeSuggestion, error) {
	if r.suggestions == nil {
		return nil, fmt.Errorf("merge suggestion collection is not initialized")
	}
	var s models.EntityMergeSuggestion
	err := r.suggestions.FindOne(ctx, bson.M{"_id": id}).Decode(&s)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrMergeSuggestionNotFound
		}
		return nil, fmt.Errorf("get merge suggestion: %w", err)
	}
	return &s, nil
}

func (r *EntityResolutionRepository) ListMergeSuggestions(
	ctx context.Context,
	status string,
	skip int64,
	limit int64,
) ([]models.EntityMergeSuggestion, int64, error) {
	if r.suggestions == nil {
		return nil, 0, fmt.Errorf("merge suggestion collection is not initialized")
	}
	filter := bson.M{}
	if status != "" {
		filter["status"] = status
	}
	total, err := r.suggestions.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, fmt.Errorf("count merge suggestions: %w", err)
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: -1}, {Key: "_id", Value: -1}}).
		SetSkip(skip).
		SetLimit(limit)

	cursor, err := r.suggestions.Find(ctx, filter, opts)
	if err != nil {
		return nil, 0, fmt.Errorf("list merge suggestions: %w", err)
	}
	defer cursor.Close(ctx)

	var out []models.EntityMergeSuggestion
	if err := cursor.All(ctx, &out); err != nil {
		return nil, 0, fmt.Errorf("decode merge suggestions: %w", err)
	}
	if out == nil {
		out = []models.EntityMergeSuggestion{}
	}
	return out, total, nil
}

func (r *EntityResolutionRepository) UpdateMergeSuggestionDecision(
	ctx context.Context,
	id bson.ObjectID,
	expectedStatuses []string,
	nextStatus string,
	reason string,
	decidedBy string,
	appliedMergeID *bson.ObjectID,
) (*models.EntityMergeSuggestion, error) {
	if r.suggestions == nil {
		return nil, fmt.Errorf("merge suggestion collection is not initialized")
	}
	now := time.Now().UTC()
	setFields := bson.M{
		"status":         nextStatus,
		"decisionReason": reason,
		"decidedBy":      decidedBy,
		"decidedAt":      now,
		"updatedAt":      now,
	}
	if appliedMergeID != nil {
		setFields["appliedMergeId"] = *appliedMergeID
	}

	var out models.EntityMergeSuggestion
	err := r.suggestions.FindOneAndUpdate(
		ctx,
		bson.M{"_id": id, "status": bson.M{"$in": expectedStatuses}},
		bson.M{"$set": setFields},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&out)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			var existing models.EntityMergeSuggestion
			if checkErr := r.suggestions.FindOne(ctx, bson.M{"_id": id}).Decode(&existing); errors.Is(checkErr, mongo.ErrNoDocuments) {
				return nil, ErrMergeSuggestionNotFound
			}
			return nil, ErrMergeSuggestionConflict
		}
		return nil, fmt.Errorf("update merge suggestion decision: %w", err)
	}
	return &out, nil
}
