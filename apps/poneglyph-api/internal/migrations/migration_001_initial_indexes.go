package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type InitialIndexesMigration struct{}

func (InitialIndexesMigration) Name() string {
	return "001_initial_indexes"
}

func (InitialIndexesMigration) Up(
	ctx context.Context,
	db *mongo.Database,
) error {
	collections := []string{
		"documents",
		"processing_jobs",
		"extraction_results",
		"entities",
		"relationships",
		"audit_logs",
		"outbox_events",
		"inbox_events",
		"app_settings",
		"entity_merge_suggestions",
		"entity_merge_records",
	}

	for _, name := range collections {
		if err := ensureCollection(ctx, db, name); err != nil {
			return err
		}
	}

	indexGroups := map[string][]mongo.IndexModel{
		"documents": {
			{
				Keys: bson.D{
					{Key: "originalFile.sha256", Value: 1},
				},
				Options: options.Index().SetName("idx_documents_sha256"),
			},
			{
				Keys: bson.D{
					{Key: "documentType", Value: 1},
					{Key: "createdAt", Value: -1},
				},
				Options: options.Index().SetName("idx_documents_type_created"),
			},
			{
				Keys: bson.D{
					{Key: "processing.status", Value: 1},
					{Key: "updatedAt", Value: -1},
				},
				Options: options.Index().SetName("idx_documents_processing_status"),
			},
			{
				Keys: bson.D{
					{Key: "verification.status", Value: 1},
					{Key: "updatedAt", Value: -1},
				},
				Options: options.Index().SetName("idx_documents_verification_status"),
			},
			{
				Keys: bson.D{
					{Key: "deletionStatus", Value: 1},
					{Key: "deletedAt", Value: -1},
				},
				Options: options.Index().SetName("idx_documents_deletion_status"),
			},
			{
				Keys: bson.D{
					{Key: "currentJobId", Value: 1},
				},
				Options: options.Index().
					SetName("idx_documents_current_job").
					SetSparse(true),
			},
			{
				Keys: bson.D{
					{Key: "activeExtractionId", Value: 1},
				},
				Options: options.Index().
					SetName("idx_documents_active_extraction").
					SetSparse(true),
			},
			{
				Keys: bson.D{
					{Key: "approvedExtractionId", Value: 1},
				},
				Options: options.Index().
					SetName("idx_documents_approved_extraction").
					SetSparse(true),
			},
			{
				Keys: bson.D{
					{Key: "createdAt", Value: -1},
				},
				Options: options.Index().SetName("idx_documents_created"),
			},
		},

		"processing_jobs": {
			{
				Keys: bson.D{
					{Key: "documentId", Value: 1},
					{Key: "createdAt", Value: -1},
				},
				Options: options.Index().SetName("idx_jobs_document_created"),
			},
			{
				Keys: bson.D{
					{Key: "status", Value: 1},
					{Key: "createdAt", Value: 1},
				},
				Options: options.Index().SetName("idx_jobs_status_created"),
			},
		},

		"extraction_results": {
			{
				Keys: bson.D{
					{Key: "documentId", Value: 1},
					{Key: "version", Value: 1},
				},
				Options: options.Index().
					SetName("uq_extractions_document_version").
					SetUnique(true),
			},
			{
				Keys: bson.D{
					{Key: "jobId", Value: 1},
				},
				Options: options.Index().
					SetName("uq_extractions_job").
					SetUnique(true),
			},
			{
				Keys: bson.D{
					{Key: "documentId", Value: 1},
					{Key: "createdAt", Value: -1},
				},
				Options: options.Index().SetName("idx_extractions_document_created"),
			},
			{
				Keys: bson.D{
					{Key: "status", Value: 1},
				},
				Options: options.Index().SetName("idx_extractions_status"),
			},
		},

		"entities": {
			{
				Keys: bson.D{
					{Key: "entityType", Value: 1},
					{Key: "canonicalName", Value: 1},
				},
				Options: options.Index().SetName("idx_entities_type_name"),
			},
			{
				Keys: bson.D{
					{Key: "aliases", Value: 1},
				},
				Options: options.Index().SetName("idx_entities_aliases"),
			},
			{
				Keys: bson.D{
					{Key: "status", Value: 1},
				},
				Options: options.Index().SetName("idx_entities_status"),
			},
		},

		"relationships": {
			{
				Keys: bson.D{
					{Key: "fromEntityId", Value: 1},
					{Key: "relationshipType", Value: 1},
				},
				Options: options.Index().SetName("idx_relationships_from"),
			},
			{
				Keys: bson.D{
					{Key: "toEntityId", Value: 1},
					{Key: "relationshipType", Value: 1},
				},
				Options: options.Index().SetName("idx_relationships_to"),
			},
			{
				Keys: bson.D{
					{Key: "sourceDocumentIds", Value: 1},
				},
				Options: options.Index().SetName("idx_relationships_source_documents"),
			},
			{
				Keys: bson.D{
					{Key: "status", Value: 1},
				},
				Options: options.Index().SetName("idx_relationships_status"),
			},
		},

		"audit_logs": {
			{
				Keys: bson.D{
					{Key: "documentId", Value: 1},
					{Key: "createdAt", Value: -1},
				},
				Options: options.Index().SetName("idx_audit_document_created"),
			},
			{
				Keys: bson.D{
					{Key: "action", Value: 1},
					{Key: "createdAt", Value: -1},
				},
				Options: options.Index().SetName("idx_audit_action_created"),
			},
		},

		"outbox_events": {
			{
				Keys: bson.D{
					{Key: "status", Value: 1},
					{Key: "nextAttemptAt", Value: 1},
				},
				Options: options.Index().SetName("idx_outbox_status_next_attempt"),
			},
			{
				Keys: bson.D{
					{Key: "leaseExpiresAt", Value: 1},
				},
				Options: options.Index().SetName("idx_outbox_lease_expiry"),
			},
			{
				Keys: bson.D{
					{Key: "createdAt", Value: 1},
				},
				Options: options.Index().SetName("idx_outbox_created"),
			},
		},

		"inbox_events": {
			{
				Keys: bson.D{
					{Key: "eventId", Value: 1},
				},
				Options: options.Index().
					SetName("uq_inbox_event_id").
					SetUnique(true),
			},
			{
				Keys: bson.D{
					{Key: "status", Value: 1},
					{Key: "receivedAt", Value: 1},
				},
				Options: options.Index().SetName("idx_inbox_status_received"),
			},
		},

		"app_settings": {
			{
				Keys: bson.D{
					{Key: "updatedAt", Value: -1},
				},
				Options: options.Index().SetName("idx_settings_updated"),
			},
		},

		"entity_merge_suggestions": {
			{
				Keys: bson.D{
					{Key: "evidenceHash", Value: 1},
				},
				Options: options.Index().SetName("idx_merge_suggestions_evidence"),
			},
			{
				Keys: bson.D{
					{Key: "status", Value: 1},
					{Key: "createdAt", Value: -1},
				},
				Options: options.Index().SetName("idx_merge_suggestions_status_created"),
			},
		},

		"entity_merge_records": {
			{
				Keys: bson.D{
					{Key: "survivingEntityId", Value: 1},
				},
				Options: options.Index().SetName("idx_merge_surviving_entity"),
			},
			{
				Keys: bson.D{
					{Key: "absorbedEntityId", Value: 1},
				},
				Options: options.Index().SetName("idx_merge_absorbed_entity"),
			},
		},
	}

	for collectionName, indexes := range indexGroups {
		if len(indexes) == 0 {
			continue
		}

		_, err := db.Collection(collectionName).Indexes().CreateMany(
			ctx,
			indexes,
		)
		if err != nil {
			return fmt.Errorf(
				"create indexes for collection %s: %w",
				collectionName,
				err,
			)
		}
	}

	return nil
}

func ensureCollection(
	ctx context.Context,
	db *mongo.Database,
	name string,
) error {
	err := db.CreateCollection(ctx, name)
	if err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return nil
		}

		names, listErr := db.ListCollectionNames(
			ctx,
			bson.D{{Key: "name", Value: name}},
		)
		if listErr != nil {
			return fmt.Errorf(
				"check collection %s: %w",
				name,
				listErr,
			)
		}

		for _, existing := range names {
			if existing == name {
				return nil
			}
		}

		return fmt.Errorf(
			"create collection %s: %w",
			name,
			err,
		)
	}

	return nil
}
