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

var ErrMergeRecordNotFound = errors.New("merge record not found")

type EntityMergeRepository struct {
	records       *mongo.Collection
	entities      *mongo.Collection
	relationships *mongo.Collection
	suggestions   *mongo.Collection
	history       *KnowledgeHistoryRepository
	client        *mongo.Client
}

func NewEntityMergeRepository(
	db *mongo.Database,
	client *mongo.Client,
	history *KnowledgeHistoryRepository,
) *EntityMergeRepository {
	var recCol, entCol, relCol, sugCol *mongo.Collection
	if db != nil {
		recCol = db.Collection("entity_merge_records")
		entCol = db.Collection("entities")
		relCol = db.Collection("relationships")
		sugCol = db.Collection("entity_merge_suggestions")
		if history == nil {
			history = NewKnowledgeHistoryRepository(db)
		}
	}
	return &EntityMergeRepository{
		records:       recCol,
		entities:      entCol,
		relationships: relCol,
		suggestions:   sugCol,
		history:       history,
		client:        client,
	}
}

func (r *EntityMergeRepository) GetByID(ctx context.Context, id bson.ObjectID) (*models.EntityMergeRecord, error) {
	if r.records == nil {
		return nil, fmt.Errorf("merge records collection is not initialized")
	}
	var rec models.EntityMergeRecord
	err := r.records.FindOne(ctx, bson.M{"_id": id}).Decode(&rec)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, ErrMergeRecordNotFound
		}
		return nil, fmt.Errorf("get merge record: %w", err)
	}
	return &rec, nil
}

func (r *EntityMergeRepository) ExecuteMerge(
	ctx context.Context,
	suggestionID *bson.ObjectID,
	survivingID bson.ObjectID,
	survivingExpectedVersion int64,
	absorbedID bson.ObjectID,
	absorbedExpectedVersion int64,
	mergedAliases []string,
	mergedNormalizedAliases []string,
	mergedAttributes bson.M,
	mergedSourceDocs []bson.ObjectID,
	mergedExtractionIDs []bson.ObjectID,
	reason string,
	approvedBy string,
	prov models.KnowledgeProvenance,
) (*models.EntityMergeRecord, error) {
	if r.records == nil || r.entities == nil || r.relationships == nil {
		return nil, fmt.Errorf("merge repository collections are not initialized")
	}

	now := time.Now().UTC()
	if prov.RecordedAt.IsZero() {
		prov.RecordedAt = now
	}

	var record *models.EntityMergeRecord

	err := r.runTx(ctx, func(txCtx context.Context) error {
		var survivingBefore, absorbedBefore models.Entity
		if err := r.entities.FindOne(txCtx, bson.M{"_id": survivingID}).Decode(&survivingBefore); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return ErrEntityNotFound
			}
			return fmt.Errorf("load surviving entity: %w", err)
		}
		if survivingBefore.Version != survivingExpectedVersion {
			return ErrEntityVersionConflict
		}

		if err := r.entities.FindOne(txCtx, bson.M{"_id": absorbedID}).Decode(&absorbedBefore); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return ErrEntityNotFound
			}
			return fmt.Errorf("load absorbed entity: %w", err)
		}
		if absorbedBefore.Version != absorbedExpectedVersion {
			return ErrEntityVersionConflict
		}

		// Repoint relationships and capture exact changes for audited reversal.
		var relChanges []models.EntityMergeRelationshipChange
		cursor, err := r.relationships.Find(txCtx, bson.M{
			"$or": []bson.M{
				{"fromEntityId": absorbedID},
				{"toEntityId": absorbedID},
			},
		})
		if err != nil {
			return fmt.Errorf("find relationships for absorbed entity: %w", err)
		}
		var rels []models.Relationship
		if err := cursor.All(txCtx, &rels); err != nil {
			_ = cursor.Close(txCtx)
			return fmt.Errorf("decode relationships: %w", err)
		}
		_ = cursor.Close(txCtx)

		for _, rel := range rels {
			newFrom := rel.FromEntityID
			newTo := rel.ToEntityID
			if newFrom == absorbedID {
				newFrom = survivingID
			}
			if newTo == absorbedID {
				newTo = survivingID
			}
			if newFrom == newTo {
				continue
			}

			if _, err := r.relationships.UpdateOne(
				txCtx,
				bson.M{"_id": rel.ID},
				bson.M{
					"$set": bson.M{
						"fromEntityId": newFrom,
						"toEntityId":   newTo,
						"updatedAt":    now,
					},
					"$inc": bson.M{"version": 1},
				},
			); err != nil {
				return fmt.Errorf("repoint relationship %s: %w", rel.ID.Hex(), err)
			}

			relChanges = append(relChanges, models.EntityMergeRelationshipChange{
				RelationshipID:       rel.ID,
				PreviousFromEntityID: rel.FromEntityID,
				PreviousToEntityID:   rel.ToEntityID,
				MergedFromEntityID:   newFrom,
				MergedToEntityID:     newTo,
			})
		}

		// Update surviving entity with version check.
		survRes, err := r.entities.UpdateOne(
			txCtx,
			bson.M{"_id": survivingID, "version": survivingExpectedVersion},
			bson.M{
				"$set": bson.M{
					"aliases":             mergedAliases,
					"normalizedAliases":   mergedNormalizedAliases,
					"attributes":          mergedAttributes,
					"sourceDocumentIds":   mergedSourceDocs,
					"extractionResultIds": mergedExtractionIDs,
					"updatedAt":           now,
				},
				"$push": bson.M{"provenance": prov},
				"$inc":  bson.M{"version": 1},
			},
		)
		if err != nil {
			return fmt.Errorf("update surviving entity: %w", err)
		}
		if survRes.MatchedCount != 1 {
			return ErrEntityVersionConflict
		}

		// Mark absorbed entity merged with redirect pointer.
		absRes, err := r.entities.UpdateOne(
			txCtx,
			bson.M{"_id": absorbedID, "version": absorbedExpectedVersion},
			bson.M{
				"$set": bson.M{
					"status":       models.EntityStatusMerged,
					"mergedIntoId": survivingID,
					"updatedAt":    now,
				},
				"$push": bson.M{"provenance": prov},
				"$inc":  bson.M{"version": 1},
			},
		)
		if err != nil {
			return fmt.Errorf("mark absorbed entity merged: %w", err)
		}
		if absRes.MatchedCount != 1 {
			return ErrEntityVersionConflict
		}

		recID := bson.NewObjectID()
		record = &models.EntityMergeRecord{
			ID:                    recID,
			SurvivingEntityID:     survivingID,
			AbsorbedEntityID:      absorbedID,
			SuggestionID:          suggestionID,
			Reason:                reason,
			ApprovedBy:            approvedBy,
			ApprovedAt:            &now,
			SurvivingEntityBefore: &survivingBefore,
			AbsorbedEntityBefore:  &absorbedBefore,
			RelationshipChanges:   relChanges,
			CreatedAt:             now,
		}
		if _, err := r.records.InsertOne(txCtx, record); err != nil {
			return fmt.Errorf("insert merge record: %w", err)
		}

		if suggestionID != nil && !suggestionID.IsZero() && r.suggestions != nil {
			if _, err := r.suggestions.UpdateOne(
				txCtx,
				bson.M{"_id": *suggestionID},
				bson.M{"$set": bson.M{
					"status":         models.MergeSuggestionApplied,
					"appliedMergeId": recID,
					"decidedBy":      approvedBy,
					"decidedAt":      now,
					"updatedAt":      now,
				}},
			); err != nil {
				return fmt.Errorf("mark suggestion applied: %w", err)
			}
		}

		if r.history != nil {
			if err := r.history.Create(txCtx, &models.KnowledgeHistoryEntry{
				TargetType: models.KnowledgeTargetEntity,
				TargetID:   survivingID,
				Action:     KnowledgeActionMergeExecuted,
				Before:     bson.M{"absorbedEntityId": absorbedID, "version": survivingBefore.Version},
				After:      bson.M{"mergeRecordId": recID, "version": survivingBefore.Version + 1},
				Provenance: prov,
				Reason:     reason,
				CreatedAt:  now,
			}); err != nil {
				return err
			}
			if err := r.history.Create(txCtx, &models.KnowledgeHistoryEntry{
				TargetType: models.KnowledgeTargetEntity,
				TargetID:   absorbedID,
				Action:     KnowledgeActionEntityMerged,
				Before:     bson.M{"status": absorbedBefore.Status, "version": absorbedBefore.Version},
				After:      bson.M{"status": models.EntityStatusMerged, "mergedIntoId": survivingID},
				Provenance: prov,
				Reason:     reason,
				CreatedAt:  now,
			}); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}
	return record, nil
}

func (r *EntityMergeRepository) ReverseMerge(
	ctx context.Context,
	mergeID bson.ObjectID,
	reason string,
	reversedBy string,
	prov models.KnowledgeProvenance,
) (*models.EntityMergeRecord, error) {
	if r.records == nil || r.entities == nil || r.relationships == nil {
		return nil, fmt.Errorf("merge repository collections are not initialized")
	}
	now := time.Now().UTC()
	if prov.RecordedAt.IsZero() {
		prov.RecordedAt = now
	}

	var updated models.EntityMergeRecord

	err := r.runTx(ctx, func(txCtx context.Context) error {
		var rec models.EntityMergeRecord
		if err := r.records.FindOne(txCtx, bson.M{"_id": mergeID}).Decode(&rec); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return ErrMergeRecordNotFound
			}
			return fmt.Errorf("load merge record: %w", err)
		}
		if rec.ReversedAt != nil {
			return fmt.Errorf("merge record %s already reversed", mergeID.Hex())
		}
		if rec.SurvivingEntityBefore == nil || rec.AbsorbedEntityBefore == nil {
			return fmt.Errorf("merge record %s lacks pre-merge snapshots", mergeID.Hex())
		}

		for _, ch := range rec.RelationshipChanges {
			if _, err := r.relationships.UpdateOne(
				txCtx,
				bson.M{"_id": ch.RelationshipID},
				bson.M{
					"$set": bson.M{
						"fromEntityId": ch.PreviousFromEntityID,
						"toEntityId":   ch.PreviousToEntityID,
						"updatedAt":    now,
					},
					"$inc": bson.M{"version": 1},
				},
			); err != nil {
				return fmt.Errorf("restore relationship %s: %w", ch.RelationshipID.Hex(), err)
			}
		}

		survBefore := rec.SurvivingEntityBefore
		if _, err := r.entities.UpdateOne(
			txCtx,
			bson.M{"_id": rec.SurvivingEntityID},
			bson.M{
				"$set": bson.M{
					"canonicalName":       survBefore.CanonicalName,
					"normalizedName":      survBefore.NormalizedName,
					"aliases":             survBefore.Aliases,
					"normalizedAliases":   survBefore.NormalizedAliases,
					"attributes":          survBefore.Attributes,
					"sourceDocumentIds":   survBefore.SourceDocumentIDs,
					"extractionResultIds": survBefore.ExtractionResultIDs,
					"status":              survBefore.Status,
					"verification":        survBefore.Verification,
					"updatedAt":           now,
				},
				"$unset": bson.M{"mergedIntoId": ""},
				"$push":  bson.M{"provenance": prov},
				"$inc":   bson.M{"version": 1},
			},
		); err != nil {
			return fmt.Errorf("restore surviving entity: %w", err)
		}

		absBefore := rec.AbsorbedEntityBefore
		if _, err := r.entities.UpdateOne(
			txCtx,
			bson.M{"_id": rec.AbsorbedEntityID},
			bson.M{
				"$set": bson.M{
					"canonicalName":       absBefore.CanonicalName,
					"normalizedName":      absBefore.NormalizedName,
					"aliases":             absBefore.Aliases,
					"normalizedAliases":   absBefore.NormalizedAliases,
					"attributes":          absBefore.Attributes,
					"sourceDocumentIds":   absBefore.SourceDocumentIDs,
					"extractionResultIds": absBefore.ExtractionResultIDs,
					"status":              absBefore.Status,
					"verification":        absBefore.Verification,
					"updatedAt":           now,
				},
				"$unset": bson.M{"mergedIntoId": ""},
				"$push":  bson.M{"provenance": prov},
				"$inc":   bson.M{"version": 1},
			},
		); err != nil {
			return fmt.Errorf("restore absorbed entity: %w", err)
		}

		res := r.records.FindOneAndUpdate(
			txCtx,
			bson.M{"_id": mergeID, "reversedAt": nil},
			bson.M{"$set": bson.M{
				"reversedAt":     now,
				"reversedBy":     reversedBy,
				"reversalReason": reason,
			}},
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		)
		if err := res.Decode(&updated); err != nil {
			return fmt.Errorf("mark merge record reversed: %w", err)
		}

		if rec.SuggestionID != nil && !rec.SuggestionID.IsZero() && r.suggestions != nil {
			_, _ = r.suggestions.UpdateOne(
				txCtx,
				bson.M{"_id": *rec.SuggestionID},
				bson.M{"$set": bson.M{
					"status":         models.MergeSuggestionReversed,
					"decisionReason": reason,
					"decidedBy":      reversedBy,
					"decidedAt":      now,
					"updatedAt":      now,
				}},
			)
		}

		if r.history != nil {
			_ = r.history.Create(txCtx, &models.KnowledgeHistoryEntry{
				TargetType: models.KnowledgeTargetEntity,
				TargetID:   rec.SurvivingEntityID,
				Action:     KnowledgeActionMergeReversed,
				Before:     bson.M{"mergeRecordId": mergeID},
				After:      bson.M{"reversedBy": reversedBy},
				Provenance: prov,
				Reason:     reason,
				CreatedAt:  now,
			})
		}

		return nil
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func (r *EntityMergeRepository) runTx(ctx context.Context, fn func(context.Context) error) error {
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
