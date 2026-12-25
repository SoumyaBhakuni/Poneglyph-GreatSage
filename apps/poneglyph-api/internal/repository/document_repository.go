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

type DocumentRepository struct {
	collection    *mongo.Collection
	jobCollection *mongo.Collection
	client        *mongo.Client
}

func NewDocumentRepository(
	db *mongo.Database,
	client *mongo.Client,
	jobCollection *mongo.Collection,
) *DocumentRepository {
	if jobCollection == nil {
		jobCollection = db.Collection("processing_jobs")
	}

	return &DocumentRepository{
		collection:    db.Collection("documents"),
		jobCollection: jobCollection,
		client:        client,
	}
}

func (r *DocumentRepository) Create(
	ctx context.Context,
	document *models.Document,
) error {
	if document == nil {
		return fmt.Errorf("document cannot be nil")
	}

	if document.ID.IsZero() {
		document.ID = bson.NewObjectID()
	}

	now := time.Now().UTC()

	if document.CreatedAt.IsZero() {
		document.CreatedAt = now
	}

	document.UpdatedAt = now

	_, err := r.collection.InsertOne(ctx, document)
	if err != nil {
		return fmt.Errorf("insert document: %w", err)
	}

	return nil
}

// CreateWithAudit atomically inserts the document and its audit record.
func (r *DocumentRepository) CreateWithAudit(
	ctx context.Context,
	audits *AuditRepository,
	document *models.Document,
	audit *models.AuditLog,
) error {
	session, err := r.client.StartSession()
	if err != nil {
		return fmt.Errorf("start MongoDB session: %w", err)
	}
	defer session.EndSession(ctx)

	_, err = session.WithTransaction(
		ctx,
		func(txCtx context.Context) (any, error) {
			if err := r.Create(txCtx, document); err != nil {
				return nil, err
			}

			if err := audits.Create(txCtx, audit); err != nil {
				return nil, err
			}

			return nil, nil
		},
	)
	if err != nil {
		return fmt.Errorf("create document and audit transaction: %w", err)
	}

	return nil
}

func (r *DocumentRepository) FindByID(
	ctx context.Context,
	id bson.ObjectID,
) (*models.Document, error) {
	var document models.Document

	err := r.collection.FindOne(
		ctx,
		bson.M{
			"_id":            id,
			"deletionStatus": bson.M{"$ne": "quarantined"},
		},
	).Decode(&document)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}

		return nil, fmt.Errorf("find document: %w", err)
	}

	return &document, nil
}

func (r *DocumentRepository) FindByIDIncludingQuarantined(
	ctx context.Context,
	id bson.ObjectID,
) (*models.Document, error) {
	var document models.Document

	err := r.collection.FindOne(
		ctx,
		bson.M{"_id": id},
	).Decode(&document)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}

		return nil, fmt.Errorf("find document including quarantined: %w", err)
	}

	return &document, nil
}

func (r *DocumentRepository) FindBySHA256(
	ctx context.Context,
	checksum string,
) ([]models.Document, error) {
	cursor, err := r.collection.Find(
		ctx,
		bson.M{
			"originalFile.sha256": checksum,
			"deletionStatus":      bson.M{"$ne": "quarantined"},
		},
		options.Find().SetSort(
			bson.D{{Key: "createdAt", Value: -1}},
		),
	)
	if err != nil {
		return nil, fmt.Errorf("find documents by checksum: %w", err)
	}
	defer cursor.Close(ctx)

	var documents []models.Document

	if err := cursor.All(ctx, &documents); err != nil {
		return nil, fmt.Errorf("decode documents: %w", err)
	}

	if documents == nil {
		documents = []models.Document{}
	}

	return documents, nil
}

func (r *DocumentRepository) List(
	ctx context.Context,
	documentType string,
	skip int64,
	limit int64,
) ([]models.Document, int64, error) {
	filter := bson.M{
		"deletionStatus": bson.M{"$ne": "quarantined"},
	}

	if documentType != "" {
		filter["documentType"] = documentType
	}

	total, err := r.collection.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, fmt.Errorf("count documents: %w", err)
	}

	findOptions := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: -1}}).
		SetSkip(skip).
		SetLimit(limit)

	cursor, err := r.collection.Find(ctx, filter, findOptions)
	if err != nil {
		return nil, 0, fmt.Errorf("list documents: %w", err)
	}
	defer cursor.Close(ctx)

	var documents []models.Document

	if err := cursor.All(ctx, &documents); err != nil {
		return nil, 0, fmt.Errorf("decode document list: %w", err)
	}

	if documents == nil {
		documents = []models.Document{}
	}

	return documents, total, nil
}

func (r *DocumentRepository) DeleteByID(
	ctx context.Context,
	id bson.ObjectID,
) error {
	_, err := r.collection.DeleteOne(ctx, bson.M{"_id": id})
	if err != nil {
		return fmt.Errorf("delete document record: %w", err)
	}

	return nil
}
