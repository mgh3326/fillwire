package eventscheduler

import (
	"context"
	_ "embed"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
)

const checkpointMigrationVersion int64 = 20261221000100

//go:embed migrations/20261221000100_event_scheduler.sql
var checkpointMigrationSQL string

// ApplyCheckpointMigration applies the embedded checkpoint schema migration.
// Its only objects are in fillwire_scheduler, including the version table.
func ApplyCheckpointMigration(ctx context.Context, dsn string) (bool, error) {
	if strings.TrimSpace(dsn) == "" {
		return false, errors.New("event-scheduler: checkpoint migration DSN is required")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return false, errors.New("event-scheduler: checkpoint migration DSN refused")
	}
	if err := validateCheckpointTLS(config); err != nil {
		return false, errors.New("event-scheduler: checkpoint migration DSN refused")
	}
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return false, errors.New("event-scheduler: checkpoint migration connection failed")
	}
	defer conn.Close(context.Background())

	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, errors.New("event-scheduler: checkpoint migration transaction failed")
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(9687, 1)`); err != nil {
		return false, errors.New("event-scheduler: checkpoint migration lock failed")
	}
	var schemaExists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'fillwire_scheduler')`).Scan(&schemaExists); err != nil {
		return false, errors.New("event-scheduler: checkpoint schema check failed")
	}
	if !schemaExists {
		if _, err := tx.Exec(ctx, `CREATE SCHEMA fillwire_scheduler`); err != nil {
			return false, errors.New("event-scheduler: checkpoint schema setup failed")
		}
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS fillwire_scheduler.event_scheduler_schema_version (
		version_id bigint PRIMARY KEY,
		applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
	)`); err != nil {
		return false, errors.New("event-scheduler: checkpoint version table setup failed")
	}
	var applied bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM fillwire_scheduler.event_scheduler_schema_version
		WHERE version_id = $1
	)`, checkpointMigrationVersion).Scan(&applied); err != nil {
		return false, errors.New("event-scheduler: checkpoint version read failed")
	}
	if applied {
		if err := tx.Commit(ctx); err != nil {
			return false, errors.New("event-scheduler: checkpoint migration commit failed")
		}
		return false, nil
	}
	var latest int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(version_id), 0)
		FROM fillwire_scheduler.event_scheduler_schema_version`).Scan(&latest); err != nil {
		return false, errors.New("event-scheduler: checkpoint version read failed")
	}
	if latest > checkpointMigrationVersion {
		return false, errors.New("event-scheduler: checkpoint schema version is newer than this binary")
	}
	up, err := migrationUp(checkpointMigrationSQL)
	if err != nil {
		return false, errors.New("event-scheduler: embedded checkpoint migration is invalid")
	}
	for _, statement := range strings.Split(up, ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err := tx.Exec(ctx, statement); err != nil {
			return false, errors.New("event-scheduler: checkpoint migration failed")
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO fillwire_scheduler.event_scheduler_schema_version (version_id) VALUES ($1)`, checkpointMigrationVersion); err != nil {
		return false, errors.New("event-scheduler: checkpoint version write failed")
	}
	if err := tx.Commit(ctx); err != nil {
		return false, errors.New("event-scheduler: checkpoint migration commit failed")
	}
	return true, nil
}

func migrationUp(raw string) (string, error) {
	const upMarker = "-- +goose Up"
	const downMarker = "-- +goose Down"
	start := strings.Index(raw, upMarker)
	end := strings.Index(raw, downMarker)
	if start < 0 || end <= start {
		return "", errors.New("invalid goose migration")
	}
	up := strings.TrimSpace(raw[start+len(upMarker) : end])
	up = strings.Replace(up, "CREATE SCHEMA fillwire_scheduler;", "CREATE SCHEMA IF NOT EXISTS fillwire_scheduler;", 1)
	up = strings.Replace(up, "CREATE TABLE fillwire_scheduler.checkpoints (", "CREATE TABLE IF NOT EXISTS fillwire_scheduler.checkpoints (", 1)
	if !strings.HasPrefix(up, "CREATE SCHEMA IF NOT EXISTS fillwire_scheduler;") {
		return "", errors.New("unexpected migration schema")
	}
	return strings.TrimPrefix(up, "CREATE SCHEMA IF NOT EXISTS fillwire_scheduler;"), nil
}
