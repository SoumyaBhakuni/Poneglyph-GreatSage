package database

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type MongoDB struct {
	Client   *mongo.Client
	Database *mongo.Database
}

func Connect(
	ctx context.Context,
	uri string,
	databaseName string,
	log *slog.Logger,
) (*MongoDB, error) {
	clientOptions := options.Client().
		ApplyURI(uri).
		SetServerSelectionTimeout(10 * time.Second).
		SetConnectTimeout(10 * time.Second).
		SetMaxPoolSize(50).
		SetMinPoolSize(5)

	client, err := mongo.Connect(clientOptions)
	if err != nil {
		return nil, fmt.Errorf("create MongoDB client: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if err := client.Ping(pingCtx, nil); err != nil {
		disconnectCtx, disconnectCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer disconnectCancel()

		_ = client.Disconnect(disconnectCtx)

		return nil, fmt.Errorf("ping MongoDB: %w", err)
	}

	db := &MongoDB{
		Client:   client,
		Database: client.Database(databaseName),
	}

	log.Info(
		"MongoDB connection established",
		slog.String("database", databaseName),
	)

	return db, nil
}

func (db *MongoDB) Ping(ctx context.Context) error {
	if db == nil || db.Client == nil {
		return fmt.Errorf("MongoDB client is not initialized")
	}

	return db.Client.Ping(ctx, nil)
}

func (db *MongoDB) Close(ctx context.Context) error {
	if db == nil || db.Client == nil {
		return nil
	}

	return db.Client.Disconnect(ctx)
}
