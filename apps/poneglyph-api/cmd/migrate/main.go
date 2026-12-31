package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"poneglyph-api/internal/config"
	"poneglyph-api/internal/database"
	"poneglyph-api/internal/logger"
	"poneglyph-api/internal/migrations"
)

func main() {
	if err := run(); err != nil {
		log.Printf("Migration failed: %v", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	log := logger.New(cfg.Environment)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		90*time.Second,
	)
	defer cancel()

	db, err := database.Connect(
		ctx,
		cfg.MongoURI,
		cfg.MongoDatabase,
		log,
	)
	if err != nil {
		return fmt.Errorf("connect to MongoDB: %w", err)
	}

	defer func() {
		closeCtx, closeCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer closeCancel()

		if err := db.Close(closeCtx); err != nil {
			log.Error(
				"Failed to close MongoDB connection",
				"error", err,
			)
		}
	}()

	log.Info("Starting database migrations")

	if err := migrations.Run(ctx, db.Database, log); err != nil {
		return fmt.Errorf("run database migrations: %w", err)
	}

	log.Info("All database migrations completed successfully")

	return nil
}
