package migrations

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

type Runner struct {
	pool *pgxpool.Pool
}

func NewRunner(pool *pgxpool.Pool) *Runner {
	return &Runner{pool: pool}
}

func (r *Runner) Up(ctx context.Context) error {
	entries, err := fs.Glob(migrationFS, "migrations/*.sql")
	if err != nil {
		return fmt.Errorf("discover migrations: %w", err)
	}

	sort.Strings(entries)

	for _, name := range entries {
		raw, err := migrationFS.ReadFile(name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}

		sqlText := strings.TrimSpace(string(raw))

		sum := sha256.Sum256([]byte(sqlText))
		checksum := hex.EncodeToString(sum[:])

		version := strings.TrimSuffix(
			name[strings.LastIndex(name, "/")+1:],
			".sql",
		)

		tx, err := r.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin migration tx %s: %w", version, err)
		}

		_, err = tx.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS schema_migrations (
				version    TEXT PRIMARY KEY,
				checksum   TEXT NOT NULL,
				applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)
		`)
		if err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("ensure schema_migrations: %w", err)
		}

		var existingChecksum string

		err = tx.QueryRow(
			ctx,
			`SELECT checksum FROM schema_migrations WHERE version = $1`,
			version,
		).Scan(&existingChecksum)

		switch {
		case err == nil:
			if existingChecksum != checksum {
				_ = tx.Rollback(ctx)
				return fmt.Errorf(
					"migration checksum mismatch for %s",
					version,
				)
			}

			if err := tx.Commit(ctx); err != nil {
				return fmt.Errorf(
					"commit migration verification %s: %w",
					version,
					err,
				)
			}

			continue

		case errors.Is(err, pgx.ErrNoRows):
			// Migration has not been applied. Continue below.

		default:
			_ = tx.Rollback(ctx)
			return fmt.Errorf(
				"check migration %s: %w",
				version,
				err,
			)
		}

		if _, err := tx.Exec(ctx, sqlText); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("apply migration %s: %w", version, err)
		}

		if _, err := tx.Exec(
			ctx,
			`INSERT INTO schema_migrations (version, checksum)
			 VALUES ($1, $2)`,
			version,
			checksum,
		); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", version, err)
		}

		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", version, err)
		}
	}

	return nil
}
