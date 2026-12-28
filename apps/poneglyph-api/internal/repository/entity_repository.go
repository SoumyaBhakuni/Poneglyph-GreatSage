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
	ErrEntityNotFound        = errors.New("entity not found")
	ErrEntityVersionConflict = errors.New("entity version conflict")
)

type EntityListFilter struct {
	EntityType         string
	Status             string
	VerificationStatus string
	NormalizedName     string
	SourceDocumentID   *bson.ObjectID
	CreatedAfter       *time.Time
	CreatedBefore      *time.Time
	UpdatedAfter       *time.Time
	UpdatedBefore      *time.Time
	Skip               int64
	Limit              int64
}

type EntityRepository struct {
	collection *mongo.Collection
	history    *KnowledgeHistoryRepository
	client     *mongo.Client
}

func NewEntityRepository(
	db *mongo.Database,
	client *mongo.Client,
	history *KnowledgeHistoryRepository,
) *EntityRepository {
	var col *mongo.Collection
	if db != nil {
		col = db.Collection("entities")
		if history == nil {
			history = NewKnowledgeHistoryRepository(db)
		}
	}
	return &EntityRepository{
		collection: col,
		history:    history,
		client:     client,
	}
}

func (r *EntityRepository) Create(ctx context.Context, entity *models.Entity) error {
	if entity == nil {
		return fmt.Errorf("entity cannot be nil")
	}
	if entity.ID.IsZero() {
		entity.ID = bson.NewObjectID()
	}
	now := time.Now().UTC()
	if entity.CreatedAt.IsZero() {
		entity.CreatedAt = now
	}
	entity.UpdatedAt = now
	if entity.Version <= 0 {
		entity.Version = 1
	}
	if entity.Aliases == nil {
		entity.Aliases = []string{}
	}

	if _, err := r.collection.InsertOne(ctx, entity); err != nil {
		return fmt.Errorf("insert entity: %w", err)
	}
	return nil
}

func (r *EntityRepository) CreateWithHistory(
	ctx context.Context,
	entity *models.Entity,
	entry *models.KnowledgeHistoryEntry,
) error {
	if entity == nil {
		return fmt.Errorf("entity cannot be nil")
	}
	if entity.ID.IsZero() {
		entity.ID = bson.NewObjectID()
	}
	if entry != nil && entry.TargetID.IsZero() {
		entry.TargetID = entity.ID
		entry.TargetType = models.KnowledgeTargetEntity
	}

	return r.runTx(ctx, func(txCtx context.Context) error {
		if err := r.Create(txCtx, entity); err != nil {
			return err
		}
		if entry != nil {
			if err := r.history.Create(txCtx, entry); err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *EntityRepository) GetByID(ctx context.Context, id bson.ObjectID) (*models.Entity, error) {
	var entity models.Entity
	err := r.collection.FindOne(ctx, bson.M{"_id": id}).Decode(&entity)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrEntityNotFound
		}
		return nil, fmt.Errorf("get entity by id: %w", err)
	}
	return &entity, nil
}

func (r *EntityRepository) GetByIDs(ctx context.Context, ids []bson.ObjectID) ([]models.Entity, error) {
	if len(ids) == 0 {
		return []models.Entity{}, nil
	}
	cursor, err := r.collection.Find(ctx, bson.M{"_id": bson.M{"$in": ids}})
	if err != nil {
		return nil, fmt.Errorf("get entities by ids: %w", err)
	}
	defer cursor.Close(ctx)

	var entities []models.Entity
	if err := cursor.All(ctx, &entities); err != nil {
		return nil, fmt.Errorf("decode entities: %w", err)
	}
	if entities == nil {
		entities = []models.Entity{}
	}
	return entities, nil
}

func (r *EntityRepository) FindByNormalizedName(
	ctx context.Context,
	entityType string,
	normalizedName string,
) ([]models.Entity, error) {
	filter := bson.M{"normalizedName": normalizedName}
	if entityType != "" {
		filter["entityType"] = entityType
	}
	return r.findEntities(ctx, filter)
}

func (r *EntityRepository) FindByAlias(
	ctx context.Context,
	entityType string,
	normalizedAlias string,
) ([]models.Entity, error) {
	filter := bson.M{"normalizedAliases": normalizedAlias}
	if entityType != "" {
		filter["entityType"] = entityType
	}
	return r.findEntities(ctx, filter)
}

func (r *EntityRepository) FindByIdentifier(
	ctx context.Context,
	entityType string,
	field string,
	value string,
) ([]models.Entity, error) {
	if field == "" || value == "" {
		return []models.Entity{}, nil
	}
	filter := bson.M{"attributes." + field: value}
	if entityType != "" {
		filter["entityType"] = entityType
	}
	return r.findEntities(ctx, filter)
}

func (r *EntityRepository) List(
	ctx context.Context,
	filter EntityListFilter,
) ([]models.Entity, int64, error) {
	query := bson.M{}
	if filter.EntityType != "" {
		query["entityType"] = filter.EntityType
	}
	if filter.Status != "" {
		query["status"] = filter.Status
	}
	if filter.VerificationStatus != "" {
		query["verification.status"] = filter.VerificationStatus
	}
	if filter.NormalizedName != "" {
		query["normalizedName"] = filter.NormalizedName
	}
	if filter.SourceDocumentID != nil && !filter.SourceDocumentID.IsZero() {
		query["sourceDocumentIds"] = *filter.SourceDocumentID
	}
	addTimeRange(query, "createdAt", filter.CreatedAfter, filter.CreatedBefore)
	addTimeRange(query, "updatedAt", filter.UpdatedAfter, filter.UpdatedBefore)

	total, err := r.collection.CountDocuments(ctx, query)
	if err != nil {
		return nil, 0, fmt.Errorf("count entities: %w", err)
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
		return nil, 0, fmt.Errorf("list entities: %w", err)
	}
	defer cursor.Close(ctx)

	var entities []models.Entity
	if err := cursor.All(ctx, &entities); err != nil {
		return nil, 0, fmt.Errorf("decode entities: %w", err)
	}
	if entities == nil {
		entities = []models.Entity{}
	}
	return entities, total, nil
}

func (r *EntityRepository) UpdateWithVersion(
	ctx context.Context,
	id bson.ObjectID,
	expectedVersion int64,
	setFields bson.M,
	unsetFields bson.M,
	pushFields bson.M,
	pullFields bson.M,
	entry *models.KnowledgeHistoryEntry,
) (*models.Entity, error) {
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
	if len(pullFields) > 0 {
		update["$pull"] = pullFields
	}

	var updated models.Entity
	err := r.runTx(ctx, func(txCtx context.Context) error {
		filter := bson.M{"_id": id, "version": expectedVersion}
		res := r.collection.FindOneAndUpdate(
			txCtx,
			filter,
			update,
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		)
		if err := res.Decode(&updated); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				var existing models.Entity
				if checkErr := r.collection.FindOne(txCtx, bson.M{"_id": id}).Decode(&existing); errors.Is(checkErr, mongo.ErrNoDocuments) {
					return ErrEntityNotFound
				}
				return ErrEntityVersionConflict
			}
			return fmt.Errorf("update entity: %w", err)
		}

		if entry != nil {
			if entry.TargetID.IsZero() {
				entry.TargetID = id
				entry.TargetType = models.KnowledgeTargetEntity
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

func (r *EntityRepository) Exists(ctx context.Context, id bson.ObjectID) (bool, error) {
	count, err := r.collection.CountDocuments(ctx, bson.M{"_id": id}, options.Count().SetLimit(1))
	if err != nil {
		return false, fmt.Errorf("check entity exists: %w", err)
	}
	return count > 0, nil
}

func (r *EntityRepository) GetHistory(
	ctx context.Context,
	id bson.ObjectID,
	skip int64,
	limit int64,
) ([]models.KnowledgeHistoryEntry, int64, error) {
	return r.history.ListByEntity(ctx, id, skip, limit)
}

func (r *EntityRepository) findEntities(ctx context.Context, filter bson.M) ([]models.Entity, error) {
	cursor, err := r.collection.Find(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("query entities: %w", err)
	}
	defer cursor.Close(ctx)

	var entities []models.Entity
	if err := cursor.All(ctx, &entities); err != nil {
		return nil, fmt.Errorf("decode entities: %w", err)
	}
	if entities == nil {
		entities = []models.Entity{}
	}
	return entities, nil
}

func (r *EntityRepository) runTx(ctx context.Context, fn func(context.Context) error) error {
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

func addTimeRange(query bson.M, field string, after *time.Time, before *time.Time) {
	if after == nil && before == nil {
		return
	}
	rng := bson.M{}
	if after != nil {
		rng["$gte"] = after.UTC()
	}
	if before != nil {
		rng["$lte"] = before.UTC()
	}
	query[field] = rng
}
