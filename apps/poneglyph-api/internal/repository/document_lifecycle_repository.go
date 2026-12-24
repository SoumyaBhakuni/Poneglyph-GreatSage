package repository

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
)

func (r *DocumentRepository) QuarantineWithAudit(
	ctx context.Context,
	audits *AuditRepository,
	id bson.ObjectID,
	audit *models.AuditLog,
) (bool, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return false, fmt.Errorf("start MongoDB session: %w", err)
	}
	defer session.EndSession(ctx)

	updated := false

	_, err = session.WithTransaction(
		ctx,
		func(txCtx context.Context) (any, error) {
			updated = false

			now := time.Now().UTC()

			result, err := r.collection.UpdateOne(
				txCtx,
				bson.M{
					"_id":            id,
					"deletionStatus": "active",
				},
				bson.M{
					"$set": bson.M{
						"deletionStatus": "quarantined",
						"deletedAt":      now,
						"updatedAt":      now,
					},
				},
			)
			if err != nil {
				return nil, fmt.Errorf("quarantine document: %w", err)
			}

			if result.ModifiedCount != 1 {
				return nil, nil
			}

			if err := audits.Create(txCtx, audit); err != nil {
				return nil, fmt.Errorf("write quarantine audit: %w", err)
			}

			updated = true
			return nil, nil
		},
	)

	if err != nil {
		return false, fmt.Errorf("quarantine transaction: %w", err)
	}

	return updated, nil
}

func (r *DocumentRepository) RestoreWithAudit(
	ctx context.Context,
	audits *AuditRepository,
	id bson.ObjectID,
	audit *models.AuditLog,
) (bool, error) {
	session, err := r.client.StartSession()
	if err != nil {
		return false, fmt.Errorf("start MongoDB session: %w", err)
	}
	defer session.EndSession(ctx)

	updated := false

	_, err = session.WithTransaction(
		ctx,
		func(txCtx context.Context) (any, error) {
			updated = false

			now := time.Now().UTC()

			result, err := r.collection.UpdateOne(
				txCtx,
				bson.M{
					"_id":            id,
					"deletionStatus": "quarantined",
				},
				bson.M{
					"$set": bson.M{
						"deletionStatus": "active",
						"updatedAt":      now,
					},
					"$unset": bson.M{
						"deletedAt": "",
					},
				},
			)
			if err != nil {
				return nil, fmt.Errorf("restore document: %w", err)
			}

			if result.ModifiedCount != 1 {
				return nil, nil
			}

			if err := audits.Create(txCtx, audit); err != nil {
				return nil, fmt.Errorf("write restoration audit: %w", err)
			}

			updated = true
			return nil, nil
		},
	)

	if err != nil {
		return false, fmt.Errorf("restore transaction: %w", err)
	}

	return updated, nil
}
