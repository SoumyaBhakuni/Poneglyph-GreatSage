package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"poneglyph-api/internal/models"
)

const (
	KnowledgeActionEntityCreated    = "entity.created"
	KnowledgeActionEntityUpdated    = "entity.updated"
	KnowledgeActionAttributeAdded   = "entity.attribute_added"
	KnowledgeActionAttributeUpdated = "entity.attribute_updated"
	KnowledgeActionAttributeRemoved = "entity.attribute_removed"
	KnowledgeActionAliasAdded       = "entity.alias_added"
	KnowledgeActionAliasRemoved     = "entity.alias_removed"
	KnowledgeActionDocumentLinked   = "entity.document_linked"
	KnowledgeActionEntityArchived   = "entity.archived"
	KnowledgeActionEntityRestored   = "entity.restored"
	KnowledgeActionEntityMerged     = "entity.merged"

	KnowledgeActionRelationshipCreated     = "relationship.created"
	KnowledgeActionRelationshipUpdated     = "relationship.updated"
	KnowledgeActionRelationshipDeactivated = "relationship.deactivated"
	KnowledgeActionRelationshipRestored    = "relationship.restored"

	KnowledgeActionResolutionDecided = "resolution.decided"
	KnowledgeActionMergeApproved     = "merge.approved"
	KnowledgeActionMergeRejected     = "merge.rejected"
	KnowledgeActionMergeExecuted     = "merge.executed"
	KnowledgeActionMergeReversed     = "merge.reversed"
)

type KnowledgeHistoryFilter struct {
	TargetType string
	TargetID   *bson.ObjectID
	Action     string
	From       *time.Time
	To         *time.Time
	Skip       int64
	Limit      int64
}

type KnowledgeHistoryRepository struct {
	collection *mongo.Collection
}

func NewKnowledgeHistoryRepository(db *mongo.Database) *KnowledgeHistoryRepository {
	var col *mongo.Collection
	if db != nil {
		col = db.Collection("knowledge_history")
	}
	return &KnowledgeHistoryRepository{
		collection: col,
	}
}

func (r *KnowledgeHistoryRepository) Create(
	ctx context.Context,
	entry *models.KnowledgeHistoryEntry,
) error {
	if entry == nil {
		return fmt.Errorf("knowledge history entry cannot be nil")
	}
	if entry.TargetType == "" {
		return fmt.Errorf("target type is required")
	}
	if entry.TargetID.IsZero() {
		return fmt.Errorf("target id is required")
	}
	if entry.Action == "" {
		return fmt.Errorf("action is required")
	}

	if entry.ID.IsZero() {
		entry.ID = bson.NewObjectID()
	}

	now := time.Now().UTC()
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = now
	}
	if entry.Provenance.RecordedAt.IsZero() {
		entry.Provenance.RecordedAt = entry.CreatedAt
	}

	_, err := r.collection.InsertOne(ctx, entry)
	if err != nil {
		return fmt.Errorf("insert knowledge history entry: %w", err)
	}
	return nil
}

func (r *KnowledgeHistoryRepository) ListByEntity(
	ctx context.Context,
	entityID bson.ObjectID,
	skip int64,
	limit int64,
) ([]models.KnowledgeHistoryEntry, int64, error) {
	return r.List(ctx, KnowledgeHistoryFilter{
		TargetType: models.KnowledgeTargetEntity,
		TargetID:   &entityID,
		Skip:       skip,
		Limit:      limit,
	})
}

func (r *KnowledgeHistoryRepository) ListByRelationship(
	ctx context.Context,
	relationshipID bson.ObjectID,
	skip int64,
	limit int64,
) ([]models.KnowledgeHistoryEntry, int64, error) {
	return r.List(ctx, KnowledgeHistoryFilter{
		TargetType: models.KnowledgeTargetRelationship,
		TargetID:   &relationshipID,
		Skip:       skip,
		Limit:      limit,
	})
}

func (r *KnowledgeHistoryRepository) List(
	ctx context.Context,
	filter KnowledgeHistoryFilter,
) ([]models.KnowledgeHistoryEntry, int64, error) {
	query := bson.M{}
	if filter.TargetType != "" {
		query["targetType"] = filter.TargetType
	}
	if filter.TargetID != nil && !filter.TargetID.IsZero() {
		query["targetId"] = *filter.TargetID
	}
	if filter.Action != "" {
		query["action"] = filter.Action
	}
	if filter.From != nil || filter.To != nil {
		rangeFilter := bson.M{}
		if filter.From != nil {
			rangeFilter["$gte"] = filter.From.UTC()
		}
		if filter.To != nil {
			rangeFilter["$lte"] = filter.To.UTC()
		}
		query["createdAt"] = rangeFilter
	}

	total, err := r.collection.CountDocuments(ctx, query)
	if err != nil {
		return nil, 0, fmt.Errorf("count knowledge history: %w", err)
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: -1}, {Key: "_id", Value: -1}}).
		SetSkip(filter.Skip).
		SetLimit(limit)

	cursor, err := r.collection.Find(ctx, query, opts)
	if err != nil {
		return nil, 0, fmt.Errorf("list knowledge history: %w", err)
	}
	defer cursor.Close(ctx)

	var entries []models.KnowledgeHistoryEntry
	if err := cursor.All(ctx, &entries); err != nil {
		return nil, 0, fmt.Errorf("decode knowledge history: %w", err)
	}
	if entries == nil {
		entries = []models.KnowledgeHistoryEntry{}
	}
	return entries, total, nil
}
