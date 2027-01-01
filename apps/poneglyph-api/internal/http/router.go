package http

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"poneglyph-api/internal/config"
	"poneglyph-api/internal/database"
	"poneglyph-api/internal/http/handlers"
	"poneglyph-api/internal/http/middleware"
	"poneglyph-api/internal/knowledge"
	"poneglyph-api/internal/repository"
	"poneglyph-api/internal/storage"
)

func NewRouter(
	db *database.MongoDB,
	objectStorage *storage.S3Storage,
	cfg *config.Config,
	log *slog.Logger,
	environment string,
) *gin.Engine {
	if strings.EqualFold(environment, "production") {
		gin.SetMode(gin.ReleaseMode)
	} else {
		gin.SetMode(gin.DebugMode)
	}

	router := gin.New()
	router.Use(gin.Recovery())

	router.GET("/", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"name":    "Poneglyph API",
			"version": "0.1.0",
			"status":  "running",
		})
	})

	healthHandler := handlers.NewHealthHandler(
		db,
		objectStorage,
		log,
	)

	health := router.Group("/health")
	{
		health.GET("/live", healthHandler.Live)
		health.GET("/ready", healthHandler.Ready)
	}

	documentRepository := repository.NewDocumentRepository(
		db.Database,
		db.Client,
		db.Database.Collection("processing_jobs"),
	)

	auditRepository := repository.NewAuditRepository(db.Database)
	jobRepository := repository.NewProcessingJobRepository(
		db.Database,
		db.Client,
	)

	documentHandler := handlers.NewDocumentHandler(
		documentRepository,
		auditRepository,
		jobRepository,
		objectStorage,
		cfg,
		log,
	)

	lifecycleHandler := handlers.NewDocumentLifecycleHandler(
		documentRepository,
		auditRepository,
		log,
	)

	jobHandler := handlers.NewProcessingJobHandler(
		jobRepository,
		log,
	)

	processingInputHandler := handlers.NewProcessingInputHandler(
		documentRepository,
		jobRepository,
		objectStorage,
		cfg,
		log,
	)

	documents := router.Group("/documents")
	{
		documents.POST("", documentHandler.Upload)
		documents.GET("", documentHandler.List)
		documents.GET("/:id", documentHandler.Get)

		documents.DELETE("/:id", lifecycleHandler.Quarantine)
		documents.POST("/:id/restore", lifecycleHandler.Restore)
	}

	// Public job routes expose job metadata and user-controlled operations.
	// Worker lease lifecycle operations are deliberately not registered here.
	processingJobs := router.Group("/processing-jobs")
	{
		processingJobs.GET("", jobHandler.List)
		processingJobs.GET("/:id", jobHandler.Get)
		processingJobs.POST("/:id/cancel", jobHandler.Cancel)
		processingJobs.POST("/:id/retry", jobHandler.Retry)
	}

	// All worker operations require the shared worker authentication token.
	// Lease operations additionally require the lease token in their bodies.
	internalV1 := router.Group("/internal/v1")
	internalV1.Use(middleware.WorkerAuth(cfg.WorkerAuthToken))
	{
		internalV1.GET(
			"/documents/:id/processing-input",
			processingInputHandler.GetProcessingInput,
		)

		internalV1.GET(
			"/processing-jobs/:id/control",
			jobHandler.Control,
		)
		internalV1.POST(
			"/processing-jobs/:id/start",
			jobHandler.Start,
		)
		internalV1.POST(
			"/processing-jobs/:id/heartbeat",
			jobHandler.Heartbeat,
		)
		internalV1.POST(
			"/processing-jobs/:id/complete",
			jobHandler.Complete,
		)
		internalV1.POST(
			"/processing-jobs/:id/fail",
			jobHandler.Fail,
		)
	}

	// Knowledge management repositories, services, and routes (Phase 5).
	historyRepo := repository.NewKnowledgeHistoryRepository(db.Database)
	entityRepo := repository.NewEntityRepository(
		db.Database,
		db.Client,
		historyRepo,
	)
	relRepo := repository.NewRelationshipRepository(
		db.Database,
		db.Client,
		historyRepo,
	)
	resRepo := repository.NewEntityResolutionRepository(db.Database)
	mergeRepo := repository.NewEntityMergeRepository(
		db.Database,
		db.Client,
		historyRepo,
	)

	entityService := knowledge.NewEntityService(
		entityRepo,
		historyRepo,
		documentRepository,
	)
	relationshipService := knowledge.NewRelationshipService(
		relRepo,
		entityRepo,
		documentRepository,
	)
	resolutionService := knowledge.NewResolutionService(
		entityRepo,
		resRepo,
	)
	mergeService := knowledge.NewMergeService(
		entityRepo,
		resRepo,
		mergeRepo,
	)

	knowledgeHandler := handlers.NewKnowledgeHandler(
		entityService,
		entityRepo,
		relationshipService,
		relRepo,
		resolutionService,
		resRepo,
		mergeService,
		mergeRepo,
	)

	apiV1 := router.Group("/api/v1")
	knowledgeHandler.RegisterRoutes(apiV1)

	return router
}
