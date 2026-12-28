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
	ErrRelationshipNotFound        = errors.New("relationship not found")
	ErrRelationshipVersionConflict = errors.New("relationship version conflict")
	ErrRelationshipLocked          = errors.New("relationship is locked")
)

type RelationshipListFilter struct {
	EntityID           *bson.ObjectID
	FromEntityID       *bson.ObjectID
	ToEntityID         *bson.ObjectID
	RelationshipType   string
	Status             string
	VerificationStatus string
	Skip               int64
	Limit              int64
}

type RelationshipRepository struct {
	collection *mongo.Collection
	history    *KnowledgeHistoryRepository
	client     *mongo.Client
}

func NewRelationshipRepository(
	db *mongo.Database,
	client *mongo.Client,
	history *KnowledgeHistoryRepository,
) *RelationshipRepository {
	var col *mongo.Collection
	if db != nil {
		col = db.Collection("relationships")
		if history == nil {
			history = NewKnowledgeHistoryRepository(db)
		}
	}
	return &RelationshipRepository{
		collection: col,
		history:    history,
		client:     client,
	}
}

func (r *RelationshipRepository) Create(ctx context.Context, rel *models.Relationship) error {
	if rel == nil {
		return fmt.Errorf("relationship cannot be nil")
	}
	if r.collection == nil {
		return fmt.Errorf("relationship repository collection is not initialized")
	}
	if rel.ID.IsZero() {
		rel.ID = bson.NewObjectID()
	}
	now := time.Now().UTC()
	if rel.CreatedAt.IsZero() {
		rel.CreatedAt = now
	}
	rel.UpdatedAt = now
	if rel.Version <= 0 {
		rel.Version = 1
	}
	if rel.Status == "" {
		rel.Status = models.RelationshipStatusActive
	}
	if rel.SourceDocumentIDs == nil {
		rel.SourceDocumentIDs = []bson.ObjectID{}
	}

	if _, err := r.collection.InsertOne(ctx, rel); err != nil {
		return fmt.Errorf("insert relationship: %w", err)
	}
	return nil
}

func (r *RelationshipRepository) CreateWithHistory(
	ctx context.Context,
	rel *models.Relationship,
	entry *models.KnowledgeHistoryEntry,
) error {
	if rel == nil {
		return fmt.Errorf("relationship cannot be nil")
	}
	if rel.ID.IsZero() {
		rel.ID = bson.NewObjectID()
	}
	if entry != nil && entry.TargetID.IsZero() {
		entry.TargetID = rel.ID
		entry.TargetType = models.KnowledgeTargetRelationship
	}

	return r.runTx(ctx, func(txCtx context.Context) error {
		if err := r.Create(txCtx, rel); err != nil {
			return err
		}
		if entry != nil && r.history != nil {
			if err := r.history.Create(txCtx, entry); err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *RelationshipRepository) GetByID(ctx context.Context, id bson.ObjectID) (*models.Relationship, error) {
	if r.collection == nil {
		return nil, fmt.Errorf("relationship repository collection is not initialized")
	}
	var rel models.Relationship
	err := r.collection.FindOne(ctx, bson.M{"_id": id}).Decode(&rel)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrRelationshipNotFound
		}
		return nil, fmt.Errorf("get relationship by id: %w", err)
	}
	return &rel, nil
}

func (r *RelationshipRepository) List(
	ctx context.Context,
	filter RelationshipListFilter,
) ([]models.Relationship, int64, error) {
	if r.collection == nil {
		return nil, 0, fmt.Errorf("relationship repository collection is not initialized")
	}
	query := bson.M{}
	if filter.EntityID != nil && !filter.EntityID.IsZero() {
		query["$or"] = []bson.M{
			{"fromEntityId": *filter.EntityID},
			{"toEntityId": *filter.EntityID},
		}
	}
	if filter.FromEntityID != nil && !filter.FromEntityID.IsZero() {
		query["fromEntityId"] = *filter.FromEntityID
	}
	if filter.ToEntityID != nil && !filter.ToEntityID.IsZero() {
		query["toEntityId"] = *filter.ToEntityID
	}
	if filter.RelationshipType != "" {
		query["relationshipType"] = filter.RelationshipType
	}
	if filter.Status != "" {
		query["status"] = filter.Status
	}
	if filter.VerificationStatus != "" {
		query["verification.status"] = filter.VerificationStatus
	}

	total, err := r.collection.CountDocuments(ctx, query)
	if err != nil {
		return nil, 0, fmt.Errorf("count relationships: %w", err)
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "updatedAt", Value: -1}, {Key: "_id", Value: -1}}).
		SetSkip(filter.Skip).
		SetLimit(limit)

	cursor, err := r.collection.Find(ctx, query, opts)
	if err != nil {
		return nil, 0, fmt.Errorf("list relationships: %w", err)
	}
	defer cursor.Close(ctx)

	var rels []models.Relationship
	if err := cursor.All(ctx, &rels); err != nil {
		return nil, 0, fmt.Errorf("decode relationships: %w", err)
	}
	if rels == nil {
		rels = []models.Relationship{}
	}
	return rels, total, nil
}

func (r *RelationshipRepository) UpdateWithVersion(
	ctx context.Context,
	id bson.ObjectID,
	expectedVersion int64,
	setFields bson.M,
	unsetFields bson.M,
	pushFields bson.M,
	entry *models.KnowledgeHistoryEntry,
) (*models.Relationship, error) {
	if r.collection == nil {
		return nil, fmt.Errorf("relationship repository collection is not initialized")
	}
	now := time.Now().UTC()
	if setFields == nil {
		setFields = bson.M{}
	}
	setFields["updatedAt"] = now

	update := bson.M{
		"$set": setFields,
		"$inc": bson.M{"version": 1},
	}
	if len(unsetFields) > 0 {
		update["$unset"] = unsetFields
	}
	if len(pushFields) > 0 {
		update["$push"] = pushFields
	}

	var updated models.Relationship
	err := r.runTx(ctx, func(txCtx context.Context) error {
		res := r.collection.FindOneAndUpdate(
			txCtx,
			bson.M{"_id": id, "version": expectedVersion},
			update,
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		)
		if err := res.Decode(&updated); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				var existing models.Relationship
				if checkErr := r.collection.FindOne(txCtx, bson.M{"_id": id}).Decode(&existing); errors.Is(checkErr, mongo.ErrNoDocuments) {
					return ErrRelationshipNotFound
				}
				return ErrRelationshipVersionConflict
			}
			return fmt.Errorf("update relationship: %w", err)
		}

		if entry != nil && r.history != nil {
			if entry.TargetID.IsZero() {
				entry.TargetID = id
				entry.TargetType = models.KnowledgeTargetRelationship
			}
			if err := r.history.Create(txCtx, entry); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func (r *RelationshipRepository) GetHistory(
	ctx context.Context,
	id bson.ObjectID,
	skip int64,
	limit int64,
) ([]models.KnowledgeHistoryEntry, int64, error) {
	if r.history == nil {
		return []models.KnowledgeHistoryEntry{}, 0, nil
	}
	return r.history.ListByRelationship(ctx, id, skip, limit)
}

func (r *RelationshipRepository) runTx(ctx context.Context, fn func(context.Context) error) error {
	if r.client == nil {
		return fn(ctx)
	}
	session, err := r.client.StartSession()
	if err != nil {
		return fmt.Errorf("start MongoDB session: %w", err)
	}
	defer session.EndSession(ctx)

	_, err = session.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		return nil, fn(txCtx)
	})
	return err
}
