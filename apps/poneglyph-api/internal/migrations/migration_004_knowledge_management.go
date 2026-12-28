package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// KnowledgeManagementMigration adds indexes and collections for canonical
// knowledge. Existing migrations and existing records are left untouched.
type KnowledgeManagementMigration struct{}

func (KnowledgeManagementMigration) Name() string {
	return "004_knowledge_management"
}

func (KnowledgeManagementMigration) Up(ctx context.Context, db *mongo.Database) error {
	for _, name := range []string{"entity_resolution_candidates", "knowledge_history"} {
		if err := ensureCollection(ctx, db, name); err != nil {
			return err
		}
	}

	indexGroups := map[string][]mongo.IndexModel{
		"entities": {
			{Keys: bson.D{{Key: "entityType", Value: 1}, {Key: "normalizedName", Value: 1}}, Options: options.Index().SetName("idx_entities_type_normalized_name")},
			{Keys: bson.D{{Key: "entityType", Value: 1}, {Key: "normalizedAliases", Value: 1}}, Options: options.Index().SetName("idx_entities_type_normalized_aliases")},
			{Keys: bson.D{{Key: "sourceDocumentIds", Value: 1}, {Key: "updatedAt", Value: -1}}, Options: options.Index().SetName("idx_entities_source_documents")},
			{Keys: bson.D{{Key: "extractionResultIds", Value: 1}}, Options: options.Index().SetName("idx_entities_extraction_results")},
			{Keys: bson.D{{Key: "verification.status", Value: 1}, {Key: "updatedAt", Value: -1}}, Options: options.Index().SetName("idx_entities_verification_status")},
			{Keys: bson.D{{Key: "mergedIntoId", Value: 1}}, Options: options.Index().SetName("idx_entities_merged_into")},
		},
		"relationships": {
			{Keys: bson.D{{Key: "fromEntityId", Value: 1}, {Key: "status", Value: 1}, {Key: "relationshipType", Value: 1}}, Options: options.Index().SetName("idx_relationships_from_status_type")},
			{Keys: bson.D{{Key: "toEntityId", Value: 1}, {Key: "status", Value: 1}, {Key: "relationshipType", Value: 1}}, Options: options.Index().SetName("idx_relationships_to_status_type")},
			{Keys: bson.D{{Key: "extractionResultIds", Value: 1}}, Options: options.Index().SetName("idx_relationships_extraction_results")},
			{Keys: bson.D{{Key: "verification.status", Value: 1}, {Key: "updatedAt", Value: -1}}, Options: options.Index().SetName("idx_relationships_verification_status")},
		},
		"entity_resolution_candidates": {
			{Keys: bson.D{{Key: "entityAId", Value: 1}, {Key: "entityBId", Value: 1}, {Key: "status", Value: 1}}, Options: options.Index().SetName("idx_resolution_candidate_pair_status")},
			{Keys: bson.D{{Key: "status", Value: 1}, {Key: "score", Value: -1}, {Key: "createdAt", Value: -1}}, Options: options.Index().SetName("idx_resolution_candidate_queue")},
		},
		"entity_merge_suggestions": {
			{Keys: bson.D{{Key: "entityAId", Value: 1}, {Key: "entityBId", Value: 1}, {Key: "status", Value: 1}}, Options: options.Index().SetName("idx_merge_suggestions_pair_status")},
			{Keys: bson.D{{Key: "appliedMergeId", Value: 1}}, Options: options.Index().SetName("idx_merge_suggestions_applied_merge")},
		},
		"entity_merge_records": {
			{Keys: bson.D{{Key: "survivingEntityId", Value: 1}, {Key: "createdAt", Value: -1}}, Options: options.Index().SetName("idx_merge_surviving_created")},
			{Keys: bson.D{{Key: "absorbedEntityId", Value: 1}, {Key: "createdAt", Value: -1}}, Options: options.Index().SetName("idx_merge_absorbed_created")},
			{Keys: bson.D{{Key: "suggestionId", Value: 1}}, Options: options.Index().SetName("idx_merge_suggestion")},
		},
		"knowledge_history": {
			{Keys: bson.D{{Key: "targetType", Value: 1}, {Key: "targetId", Value: 1}, {Key: "createdAt", Value: -1}}, Options: options.Index().SetName("idx_knowledge_history_target")},
			{Keys: bson.D{{Key: "createdAt", Value: -1}}, Options: options.Index().SetName("idx_knowledge_history_created")},
		},
	}

	for collection, indexes := range indexGroups {
		if _, err := db.Collection(collection).Indexes().CreateMany(ctx, indexes); err != nil {
			return fmt.Errorf("create knowledge indexes for %s: %w", collection, err)
		}
	}
	return nil
}
