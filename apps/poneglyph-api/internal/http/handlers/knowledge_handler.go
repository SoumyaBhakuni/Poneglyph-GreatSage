package handlers

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/knowledge"
	"poneglyph-api/internal/models"
	"poneglyph-api/internal/repository"
)

type KnowledgeHandler struct {
	entities      *knowledge.EntityService
	entityRepo    *repository.EntityRepository
	relationships *knowledge.RelationshipService
	relRepo       *repository.RelationshipRepository
	resolution    *knowledge.ResolutionService
	resRepo       *repository.EntityResolutionRepository
	merges        *knowledge.MergeService
	mergeRepo     *repository.EntityMergeRepository
}

func NewKnowledgeHandler(
	entities *knowledge.EntityService,
	entityRepo *repository.EntityRepository,
	relationships *knowledge.RelationshipService,
	relRepo *repository.RelationshipRepository,
	resolution *knowledge.ResolutionService,
	resRepo *repository.EntityResolutionRepository,
	merges *knowledge.MergeService,
	mergeRepo *repository.EntityMergeRepository,
) *KnowledgeHandler {
	return &KnowledgeHandler{
		entities:      entities,
		entityRepo:    entityRepo,
		relationships: relationships,
		relRepo:       relRepo,
		resolution:    resolution,
		resRepo:       resRepo,
		merges:        merges,
		mergeRepo:     mergeRepo,
	}
}

func (h *KnowledgeHandler) RegisterRoutes(rg *gin.RouterGroup) {
	// Entities
	rg.POST("/entities", h.CreateEntity)
	rg.GET("/entities", h.ListEntities)
	rg.GET("/entities/:id", h.GetEntity)
	rg.PATCH("/entities/:id", h.UpdateEntity)
	rg.POST("/entities/:id/aliases", h.AddEntityAlias)
	rg.DELETE("/entities/:id/aliases", h.RemoveEntityAlias)
	rg.POST("/entities/:id/archive", h.ArchiveEntity)
	rg.POST("/entities/:id/restore", h.RestoreEntity)
	rg.GET("/entities/:id/relationships", h.ListEntityRelationships)
	rg.GET("/entities/:id/history", h.GetEntityHistory)
	rg.POST("/entities/:id/discover-candidates", h.DiscoverCandidates)

	// Resolution candidates & merge suggestions
	rg.GET("/entity-resolution-candidates", h.ListCandidates)
	rg.POST("/entity-resolution-candidates/:id/decide", h.DecideCandidate)
	rg.POST("/entity-resolution-candidates/:id/promote", h.PromoteCandidate)

	rg.GET("/entity-merge-suggestions", h.ListMergeSuggestions)
	rg.POST("/entity-merge-suggestions", h.CreateMergeSuggestion)
	rg.POST("/entity-merge-suggestions/:id/accept", h.AcceptMergeSuggestion)
	rg.POST("/entity-merge-suggestions/:id/reject", h.RejectMergeSuggestion)

	// Merge records & reversal
	rg.GET("/entity-merges/:id", h.GetMergeRecord)
	rg.POST("/entity-merges/:id/reverse", h.ReverseMerge)

	// Relationships
	rg.POST("/relationships", h.CreateRelationship)
	rg.GET("/relationships", h.ListRelationships)
	rg.GET("/relationships/:id", h.GetRelationship)
	rg.PATCH("/relationships/:id", h.UpdateRelationship)
	rg.POST("/relationships/:id/deactivate", h.DeactivateRelationship)
	rg.GET("/relationships/:id/history", h.GetRelationshipHistory)
}

type createEntityRequest struct {
	EntityType        string         `json:"entityType" binding:"required"`
	CanonicalName     string         `json:"canonicalName" binding:"required"`
	Aliases           []string       `json:"aliases"`
	Attributes        map[string]any `json:"attributes"`
	SourceDocumentIDs []string       `json:"sourceDocumentIds"`
	Reason            string         `json:"reason"`
	Actor             string         `json:"actor"`
}

func (h *KnowledgeHandler) CreateEntity(c *gin.Context) {
	if h.entities == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "entity service unavailable"})
		return
	}
	var req createEntityRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	docIDs, err := parseObjectIDs(req.SourceDocumentIDs)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid sourceDocumentIds"})
		return
	}

	ent, err := h.entities.CreateEntity(c.Request.Context(), knowledge.CreateEntityInput{
		EntityType:        req.EntityType,
		CanonicalName:     req.CanonicalName,
		Aliases:           req.Aliases,
		Attributes:        bson.M(req.Attributes),
		SourceDocumentIDs: docIDs,
		Provenance: models.KnowledgeProvenance{
			Origin: models.KnowledgeOriginManualEntry,
			Actor:  defaultActor(req.Actor),
			Reason: req.Reason,
		},
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, ent)
}

func (h *KnowledgeHandler) ListEntities(c *gin.Context) {
	if h.entityRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "entity repository unavailable"})
		return
	}
	skip, limit := parsePagination(c)
	items, total, err := h.entityRepo.List(c.Request.Context(), repository.EntityListFilter{
		EntityType: strings.TrimSpace(c.Query("entityType")),
		Status:     strings.TrimSpace(c.Query("status")),
		Skip:       skip,
		Limit:      limit,
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total, "skip": skip, "limit": limit})
}

func (h *KnowledgeHandler) GetEntity(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.entities == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "entity service unavailable"})
		return
	}
	ent, err := h.entities.GetEntity(c.Request.Context(), id)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, ent)
}

type updateEntityRequest struct {
	ExpectedVersion    int64          `json:"expectedVersion" binding:"required"`
	CanonicalName      *string        `json:"canonicalName"`
	AttributesSet      map[string]any `json:"attributesSet"`
	VerificationStatus *string        `json:"verificationStatus"`
	VerifiedBy         string         `json:"verifiedBy"`
	RejectionReason    string         `json:"rejectionReason"`
	Reason             string         `json:"reason"`
	Actor              string         `json:"actor"`
}

func (h *KnowledgeHandler) UpdateEntity(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.entities == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "entity service unavailable"})
		return
	}
	var req updateEntityRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ent, err := h.entities.UpdateEntity(c.Request.Context(), id, knowledge.UpdateEntityInput{
		ExpectedVersion:    req.ExpectedVersion,
		CanonicalName:      req.CanonicalName,
		AttributesSet:      bson.M(req.AttributesSet),
		VerificationStatus: req.VerificationStatus,
		VerifiedBy:         req.VerifiedBy,
		RejectionReason:    req.RejectionReason,
		Reason:             req.Reason,
		Provenance: models.KnowledgeProvenance{
			Origin: models.KnowledgeOriginHumanCorrection,
			Actor:  defaultActor(req.Actor),
			Reason: req.Reason,
		},
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, ent)
}

type aliasRequest struct {
	ExpectedVersion int64  `json:"expectedVersion" binding:"required"`
	Alias           string `json:"alias" binding:"required"`
	Reason          string `json:"reason"`
	Actor           string `json:"actor"`
}

func (h *KnowledgeHandler) AddEntityAlias(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	var req aliasRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ent, err := h.entities.AddAlias(c.Request.Context(), id, req.ExpectedVersion, req.Alias, models.KnowledgeProvenance{
		Origin: models.KnowledgeOriginHumanCorrection,
		Actor:  defaultActor(req.Actor),
		Reason: req.Reason,
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, ent)
}

func (h *KnowledgeHandler) RemoveEntityAlias(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	var req aliasRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ent, err := h.entities.RemoveAlias(c.Request.Context(), id, req.ExpectedVersion, req.Alias, models.KnowledgeProvenance{
		Origin: models.KnowledgeOriginHumanCorrection,
		Actor:  defaultActor(req.Actor),
		Reason: req.Reason,
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, ent)
}

type lifecycleActionRequest struct {
	ExpectedVersion int64  `json:"expectedVersion" binding:"required"`
	Reason          string `json:"reason"`
	Actor           string `json:"actor"`
}

func (h *KnowledgeHandler) ArchiveEntity(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	var req lifecycleActionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ent, err := h.entities.ArchiveEntity(c.Request.Context(), id, req.ExpectedVersion, req.Reason, models.KnowledgeProvenance{
		Origin: models.KnowledgeOriginHumanCorrection,
		Actor:  defaultActor(req.Actor),
		Reason: req.Reason,
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, ent)
}

func (h *KnowledgeHandler) RestoreEntity(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	var req lifecycleActionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	ent, err := h.entities.RestoreEntity(c.Request.Context(), id, req.ExpectedVersion, req.Reason, models.KnowledgeProvenance{
		Origin: models.KnowledgeOriginHumanCorrection,
		Actor:  defaultActor(req.Actor),
		Reason: req.Reason,
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, ent)
}

func (h *KnowledgeHandler) ListEntityRelationships(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.relRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "relationship repository unavailable"})
		return
	}
	skip, limit := parsePagination(c)
	items, total, err := h.relRepo.List(c.Request.Context(), repository.RelationshipListFilter{
		EntityID: &id,
		Status:   strings.TrimSpace(c.Query("status")),
		Skip:     skip,
		Limit:    limit,
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total, "skip": skip, "limit": limit})
}

func (h *KnowledgeHandler) GetEntityHistory(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.entityRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "entity repository unavailable"})
		return
	}
	skip, limit := parsePagination(c)
	items, total, err := h.entityRepo.GetHistory(c.Request.Context(), id, skip, limit)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total, "skip": skip, "limit": limit})
}

func (h *KnowledgeHandler) DiscoverCandidates(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.resolution == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "resolution service unavailable"})
		return
	}
	cands, err := h.resolution.DiscoverCandidatesForEntity(c.Request.Context(), id)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": cands, "total": len(cands)})
}

func (h *KnowledgeHandler) ListCandidates(c *gin.Context) {
	if h.resRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "resolution repository unavailable"})
		return
	}
	skip, limit := parsePagination(c)
	items, total, err := h.resRepo.ListCandidates(c.Request.Context(), strings.TrimSpace(c.Query("status")), skip, limit)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total, "skip": skip, "limit": limit})
}

type decideCandidateRequest struct {
	Status string `json:"status" binding:"required"`
	Reason string `json:"reason"`
	Actor  string `json:"actor"`
}

func (h *KnowledgeHandler) DecideCandidate(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.resolution == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "resolution service unavailable"})
		return
	}
	var req decideCandidateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	cand, err := h.resolution.DecideCandidate(c.Request.Context(), id, req.Status, req.Reason, defaultActor(req.Actor))
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, cand)
}

func (h *KnowledgeHandler) PromoteCandidate(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.resolution == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "resolution service unavailable"})
		return
	}
	sugg, err := h.resolution.PromoteCandidateToSuggestion(c.Request.Context(), id, nil)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, sugg)
}

func (h *KnowledgeHandler) ListMergeSuggestions(c *gin.Context) {
	if h.resRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "resolution repository unavailable"})
		return
	}
	skip, limit := parsePagination(c)
	items, total, err := h.resRepo.ListMergeSuggestions(c.Request.Context(), strings.TrimSpace(c.Query("status")), skip, limit)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total, "skip": skip, "limit": limit})
}

type createMergeSuggestionRequest struct {
	EntityAID string `json:"entityAId" binding:"required"`
	EntityBID string `json:"entityBId" binding:"required"`
	Reason    string `json:"reason"`
}

func (h *KnowledgeHandler) CreateMergeSuggestion(c *gin.Context) {
	if h.resRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "resolution repository unavailable"})
		return
	}
	var req createMergeSuggestionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	a, errA := bson.ObjectIDFromHex(req.EntityAID)
	b, errB := bson.ObjectIDFromHex(req.EntityBID)
	if errA != nil || errB != nil || a == b {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid entity pair"})
		return
	}
	sugg := &models.EntityMergeSuggestion{
		EntityAID:    a,
		EntityBID:    b,
		EvidenceHash: knowledge.ComputePairEvidenceHash(a, b, nil),
		Status:       models.MergeSuggestionPending,
	}
	if err := h.resRepo.CreateMergeSuggestion(c.Request.Context(), sugg); err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, sugg)
}

type acceptMergeRequest struct {
	SurvivingEntityID string `json:"survivingEntityId" binding:"required"`
	SourceVersion     int64  `json:"sourceVersion" binding:"required"`
	CandidateVersion  int64  `json:"candidateVersion" binding:"required"`
	Reason            string `json:"reason"`
	Actor             string `json:"actor"`
}

func (h *KnowledgeHandler) AcceptMergeSuggestion(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.merges == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "merge service unavailable"})
		return
	}
	var req acceptMergeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	survID, err := bson.ObjectIDFromHex(req.SurvivingEntityID)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid survivingEntityId"})
		return
	}
	rec, err := h.merges.AcceptSuggestion(c.Request.Context(), knowledge.AcceptMergeSuggestionInput{
		SuggestionID:      id,
		SurvivingEntityID: survID,
		SourceVersion:     req.SourceVersion,
		CandidateVersion:  req.CandidateVersion,
		Reason:            req.Reason,
		ApprovedBy:        defaultActor(req.Actor),
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, rec)
}

type rejectMergeRequest struct {
	Reason string `json:"reason"`
	Actor  string `json:"actor"`
}

func (h *KnowledgeHandler) RejectMergeSuggestion(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.merges == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "merge service unavailable"})
		return
	}
	var req rejectMergeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	sugg, err := h.merges.RejectSuggestion(c.Request.Context(), id, req.Reason, defaultActor(req.Actor))
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, sugg)
}

func (h *KnowledgeHandler) GetMergeRecord(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.mergeRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "merge repository unavailable"})
		return
	}
	rec, err := h.mergeRepo.GetByID(c.Request.Context(), id)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, rec)
}

type reverseMergeRequest struct {
	Reason string `json:"reason" binding:"required"`
	Actor  string `json:"actor"`
}

func (h *KnowledgeHandler) ReverseMerge(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.merges == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "merge service unavailable"})
		return
	}
	var req reverseMergeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	rec, err := h.merges.ReverseMerge(c.Request.Context(), id, req.Reason, defaultActor(req.Actor))
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, rec)
}

type createRelationshipRequest struct {
	FromEntityID      string         `json:"fromEntityId" binding:"required"`
	ToEntityID        string         `json:"toEntityId" binding:"required"`
	RelationshipType  string         `json:"relationshipType" binding:"required"`
	Direction         string         `json:"direction"`
	Attributes        map[string]any `json:"attributes"`
	SourceDocumentIDs []string       `json:"sourceDocumentIds"`
	Locked            bool           `json:"locked"`
	Actor             string         `json:"actor"`
	Reason            string         `json:"reason"`
}

func (h *KnowledgeHandler) CreateRelationship(c *gin.Context) {
	if h.relationships == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "relationship service unavailable"})
		return
	}
	var req createRelationshipRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	fromID, errA := bson.ObjectIDFromHex(req.FromEntityID)
	toID, errB := bson.ObjectIDFromHex(req.ToEntityID)
	if errA != nil || errB != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid entity IDs"})
		return
	}
	docIDs, err := parseObjectIDs(req.SourceDocumentIDs)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid sourceDocumentIds"})
		return
	}
	rel, err := h.relationships.CreateRelationship(c.Request.Context(), knowledge.CreateRelationshipInput{
		FromEntityID:      fromID,
		ToEntityID:        toID,
		RelationshipType:  req.RelationshipType,
		Direction:         req.Direction,
		Attributes:        bson.M(req.Attributes),
		SourceDocumentIDs: docIDs,
		Locked:            req.Locked,
		Provenance: models.KnowledgeProvenance{
			Origin: models.KnowledgeOriginManualEntry,
			Actor:  defaultActor(req.Actor),
			Reason: req.Reason,
		},
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusCreated, rel)
}

func (h *KnowledgeHandler) ListRelationships(c *gin.Context) {
	if h.relRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "relationship repository unavailable"})
		return
	}
	skip, limit := parsePagination(c)
	filter := repository.RelationshipListFilter{
		RelationshipType: strings.TrimSpace(c.Query("relationshipType")),
		Status:           strings.TrimSpace(c.Query("status")),
		Skip:             skip,
		Limit:            limit,
	}
	if raw := strings.TrimSpace(c.Query("entityId")); raw != "" {
		if id, err := bson.ObjectIDFromHex(raw); err == nil {
			filter.EntityID = &id
		}
	}
	items, total, err := h.relRepo.List(c.Request.Context(), filter)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total, "skip": skip, "limit": limit})
}

func (h *KnowledgeHandler) GetRelationship(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.relRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "relationship repository unavailable"})
		return
	}
	rel, err := h.relRepo.GetByID(c.Request.Context(), id)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, rel)
}

type updateRelationshipRequest struct {
	ExpectedVersion    int64          `json:"expectedVersion" binding:"required"`
	AttributesSet      map[string]any `json:"attributesSet"`
	VerificationStatus *string        `json:"verificationStatus"`
	VerifiedBy         string         `json:"verifiedBy"`
	RejectionReason    string         `json:"rejectionReason"`
	Locked             *bool          `json:"locked"`
	AllowLockedWrite   bool           `json:"allowLockedWrite"`
	Reason             string         `json:"reason"`
	Actor              string         `json:"actor"`
}

func (h *KnowledgeHandler) UpdateRelationship(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.relationships == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "relationship service unavailable"})
		return
	}
	var req updateRelationshipRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	rel, err := h.relationships.UpdateRelationship(c.Request.Context(), id, knowledge.UpdateRelationshipInput{
		ExpectedVersion:    req.ExpectedVersion,
		AttributesSet:      bson.M(req.AttributesSet),
		VerificationStatus: req.VerificationStatus,
		VerifiedBy:         req.VerifiedBy,
		RejectionReason:    req.RejectionReason,
		Locked:             req.Locked,
		AllowLockedWrite:   req.AllowLockedWrite,
		Reason:             req.Reason,
		Provenance: models.KnowledgeProvenance{
			Origin: models.KnowledgeOriginHumanCorrection,
			Actor:  defaultActor(req.Actor),
			Reason: req.Reason,
		},
	})
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, rel)
}

type deactivateRelationshipRequest struct {
	ExpectedVersion  int64  `json:"expectedVersion" binding:"required"`
	Reason           string `json:"reason"`
	AllowLockedWrite bool   `json:"allowLockedWrite"`
	Actor            string `json:"actor"`
}

func (h *KnowledgeHandler) DeactivateRelationship(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.relationships == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "relationship service unavailable"})
		return
	}
	var req deactivateRelationshipRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	rel, err := h.relationships.DeactivateRelationship(
		c.Request.Context(),
		id,
		req.ExpectedVersion,
		req.Reason,
		req.AllowLockedWrite,
		models.KnowledgeProvenance{
			Origin: models.KnowledgeOriginHumanCorrection,
			Actor:  defaultActor(req.Actor),
			Reason: req.Reason,
		},
	)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, rel)
}

func (h *KnowledgeHandler) GetRelationshipHistory(c *gin.Context) {
	id, ok := parseIDParam(c, "id")
	if !ok {
		return
	}
	if h.relRepo == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "relationship repository unavailable"})
		return
	}
	skip, limit := parsePagination(c)
	items, total, err := h.relRepo.GetHistory(c.Request.Context(), id, skip, limit)
	if err != nil {
		h.writeKnowledgeError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total, "skip": skip, "limit": limit})
}

func (h *KnowledgeHandler) writeKnowledgeError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, repository.ErrEntityNotFound),
		errors.Is(err, repository.ErrRelationshipNotFound),
		errors.Is(err, repository.ErrCandidateNotFound),
		errors.Is(err, repository.ErrMergeSuggestionNotFound),
		errors.Is(err, repository.ErrMergeRecordNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case errors.Is(err, repository.ErrEntityVersionConflict),
		errors.Is(err, repository.ErrRelationshipVersionConflict),
		errors.Is(err, repository.ErrMergeSuggestionConflict):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, repository.ErrRelationshipLocked):
		c.JSON(http.StatusLocked, gin.H{"error": err.Error()})
	case errors.Is(err, knowledge.ErrInvalidEntityType),
		errors.Is(err, knowledge.ErrInvalidCanonicalName),
		errors.Is(err, knowledge.ErrInvalidStatusTransition),
		errors.Is(err, knowledge.ErrInvalidEvidence),
		errors.Is(err, knowledge.ErrInvalidAttributeValue),
		errors.Is(err, knowledge.ErrInvalidRelationshipType),
		errors.Is(err, knowledge.ErrSelfRelationship),
		errors.Is(err, knowledge.ErrRelationshipEvidenceReq):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	}
}

func parseIDParam(c *gin.Context, name string) (bson.ObjectID, bool) {
	id, err := bson.ObjectIDFromHex(c.Param(name))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid " + name})
		return bson.NilObjectID, false
	}
	return id, true
}

func parseObjectIDs(raw []string) ([]bson.ObjectID, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]bson.ObjectID, 0, len(raw))
	for _, s := range raw {
		id, err := bson.ObjectIDFromHex(strings.TrimSpace(s))
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

func parsePagination(c *gin.Context) (int64, int64) {
	skip, _ := strconv.ParseInt(c.DefaultQuery("skip", "0"), 10, 64)
	limit, _ := strconv.ParseInt(c.DefaultQuery("limit", "50"), 10, 64)
	if skip < 0 {
		skip = 0
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	return skip, limit
}

func defaultActor(actor string) string {
	if strings.TrimSpace(actor) == "" {
		return "single-user"
	}
	return strings.TrimSpace(actor)
}
