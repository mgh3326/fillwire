package eventscheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// PGStore keeps checkpoints in fillwire_scheduler.checkpoints. It uses
// fillwire's own database login (the checkpoint DSN), not the market-data
// writer role.
type PGStore struct{ pool *pgxpool.Pool }

var (
	// ErrCheckpointDSN is a missing or refused checkpoint DSN.
	ErrCheckpointDSN = errors.New("event-scheduler: checkpoint DSN refused")
)

// OpenCheckpointStore connects the checkpoint pool. Remote hosts need TLS.
func OpenCheckpointStore(ctx context.Context, dsn string) (*PGStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty", ErrCheckpointDSN)
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: not a valid DSN", ErrCheckpointDSN)
	}
	if err := validateCheckpointTLS(config.ConnConfig); err != nil {
		return nil, fmt.Errorf("%w: a remote host needs sslmode=require, verify-ca or verify-full", ErrCheckpointDSN)
	}
	config.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("event-scheduler: checkpoint database connect failed")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.New("event-scheduler: checkpoint database connect failed")
	}
	return &PGStore{pool: pool}, nil
}

// validateCheckpointTLS refuses a remote host or fallback without TLS before
// any connection attempt. The migration command shares this exact policy.
func validateCheckpointTLS(conn *pgx.ConnConfig) error {
	attempts := []*pgconn.FallbackConfig{{Host: conn.Host, Port: conn.Port, TLSConfig: conn.TLSConfig}}
	attempts = append(attempts, conn.Fallbacks...)
	for _, attempt := range attempts {
		if strings.HasPrefix(attempt.Host, "/") || netpolicy.IsLoopbackHost(attempt.Host) {
			continue
		}
		if attempt.TLSConfig == nil {
			return errors.New("remote checkpoint host has no TLS config")
		}
	}
	return nil
}

// Close closes the pool.
func (s *PGStore) Close() { s.pool.Close() }

// Pool exposes the underlying pool for tests.
func (s *PGStore) Pool() *pgxpool.Pool { return s.pool }

func (s *PGStore) Load(ctx context.Context, source string) (Checkpoint, error) {
	var cursorText, lastError string
	var attempt, success pgtype.Timestamptz
	var failures int
	err := s.cycleDB(ctx).QueryRow(ctx, `
SELECT cursor::text, last_attempt_at, last_success_at, COALESCE(last_error, ''), consecutive_failures
FROM fillwire_scheduler.checkpoints WHERE source = $1`, source).
		Scan(&cursorText, &attempt, &success, &lastError, &failures)
	if errors.Is(err, pgx.ErrNoRows) {
		return Checkpoint{Source: source, Cursor: json.RawMessage(`{}`)}, nil
	}
	if err != nil {
		return Checkpoint{}, errors.New("event-scheduler: checkpoint read failed")
	}
	cp := Checkpoint{Source: source, Cursor: json.RawMessage(cursorText), LastError: lastError, ConsecutiveFailures: failures}
	if attempt.Valid {
		cp.LastAttemptAt = new(attempt.Time.UTC())
	}
	if success.Valid {
		cp.LastSuccessAt = new(success.Time.UTC())
	}
	return cp, nil
}

func normalizeCursor(cursor json.RawMessage) (string, error) {
	if len(cursor) == 0 {
		return `{}`, nil
	}
	if !json.Valid(cursor) {
		return "", errors.New("event-scheduler: checkpoint cursor is not valid JSON")
	}
	return string(cursor), nil
}

func (s *PGStore) SaveSuccess(ctx context.Context, source string, cursor json.RawMessage, attemptAt time.Time) error {
	encoded, err := normalizeCursor(cursor)
	if err != nil {
		return err
	}
	_, err = s.cycleDB(ctx).Exec(ctx, `
INSERT INTO fillwire_scheduler.checkpoints
  (source, cursor, last_attempt_at, last_success_at, last_error, consecutive_failures, updated_at)
VALUES ($1, $2::jsonb, $3::timestamptz, $3::timestamptz, '', 0, now())
ON CONFLICT (source) DO UPDATE SET
  cursor = EXCLUDED.cursor,
  last_attempt_at = EXCLUDED.last_attempt_at,
  last_success_at = EXCLUDED.last_success_at,
  last_error = '',
  consecutive_failures = 0,
  updated_at = now()`, source, encoded, attemptAt.UTC())
	if err != nil {
		return errors.New("event-scheduler: checkpoint write failed")
	}
	return nil
}

func (s *PGStore) SaveFailure(ctx context.Context, source string, cursor json.RawMessage, attemptAt time.Time, code string) error {
	var encoded any
	if len(cursor) > 0 {
		value, err := normalizeCursor(cursor)
		if err != nil {
			return err
		}
		encoded = value
	}
	if len(code) > 200 {
		code = code[:200]
	}
	_, err := s.cycleDB(ctx).Exec(ctx, `
INSERT INTO fillwire_scheduler.checkpoints
  (source, cursor, last_attempt_at, last_error, consecutive_failures, updated_at)
VALUES ($1, COALESCE($2::jsonb, '{}'::jsonb), $3::timestamptz, $4, 1, now())
ON CONFLICT (source) DO UPDATE SET
  cursor = CASE WHEN $2::jsonb IS NULL THEN fillwire_scheduler.checkpoints.cursor ELSE $2::jsonb END,
  last_attempt_at = EXCLUDED.last_attempt_at,
  last_error = EXCLUDED.last_error,
  consecutive_failures = fillwire_scheduler.checkpoints.consecutive_failures + 1,
  updated_at = now()`, source, encoded, attemptAt.UTC(), code)
	if err != nil {
		return errors.New("event-scheduler: checkpoint write failed")
	}
	return nil
}

// RecordApproval inserts an authorization once and preserves its original timestamp.
func (s *PGStore) RecordApproval(ctx context.Context, key string, cursor json.RawMessage, authorizedAt time.Time) error {
	encoded, err := normalizeCursor(cursor)
	if err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `
INSERT INTO fillwire_scheduler.checkpoints (source, cursor, last_attempt_at)
VALUES ($1, $2::jsonb, $3::timestamptz)
ON CONFLICT (source) DO NOTHING`, key, encoded, authorizedAt.UTC())
	if err == nil && tag.RowsAffected() == 1 {
		return nil
	}
	if err == nil {
		var matches bool
		err = s.pool.QueryRow(ctx, `
SELECT cursor = $2::jsonb FROM fillwire_scheduler.checkpoints WHERE source = $1`, key, encoded).Scan(&matches)
		if err == nil && matches {
			return nil
		}
	}
	return errors.New("event-scheduler: approval record write failed")
}

// SaveDaily orders attempt fields by attempt time and advances last_success_at
// independently when a superseded attempt succeeded.
func (s *PGStore) SaveDaily(ctx context.Context, source string, cursor json.RawMessage, attemptAt time.Time, code string) (bool, error) {
	encoded, err := normalizeCursor(cursor)
	if err != nil {
		return false, err
	}
	if len(code) > 200 {
		code = code[:200]
	}
	var written bool
	err = s.cycleDB(ctx).QueryRow(ctx, `
INSERT INTO fillwire_scheduler.checkpoints AS stored
  (source, cursor, last_attempt_at, last_success_at, last_error, consecutive_failures, updated_at)
VALUES ($1, $2::jsonb, $3::timestamptz,
  CASE WHEN $4 = '' THEN $3::timestamptz ELSE NULL END, $4,
  CASE WHEN $4 = '' THEN 0 ELSE 1 END, now())
ON CONFLICT (source) DO UPDATE SET
  cursor = CASE WHEN stored.last_attempt_at > EXCLUDED.last_attempt_at THEN stored.cursor ELSE EXCLUDED.cursor END,
  last_attempt_at = GREATEST(stored.last_attempt_at, EXCLUDED.last_attempt_at),
  last_success_at = GREATEST(stored.last_success_at, EXCLUDED.last_success_at),
  last_error = CASE WHEN stored.last_attempt_at > EXCLUDED.last_attempt_at THEN stored.last_error ELSE EXCLUDED.last_error END,
  consecutive_failures = CASE
    WHEN stored.last_attempt_at > EXCLUDED.last_attempt_at THEN stored.consecutive_failures
    WHEN EXCLUDED.last_error = '' THEN 0
    WHEN stored.last_attempt_at = EXCLUDED.last_attempt_at AND stored.last_error <> '' THEN stored.consecutive_failures
    ELSE stored.consecutive_failures + 1
  END,
  updated_at = now()
WHERE stored.last_attempt_at IS NULL OR stored.last_attempt_at <= EXCLUDED.last_attempt_at
   OR (EXCLUDED.last_success_at IS NOT NULL AND
       (stored.last_success_at IS NULL OR stored.last_success_at < EXCLUDED.last_success_at))
RETURNING stored.last_attempt_at = $3::timestamptz`,
		source, encoded, attemptAt.UTC(), code).Scan(&written)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, errors.New("event-scheduler: checkpoint write failed")
	}
	return written, nil
}

// SaveBaseline records a source's bootstrap cursor without marking a poll completed.
func (s *PGStore) SaveBaseline(ctx context.Context, source string, cursor json.RawMessage) error {
	conn, ok := ctx.Value(cycleConnKey{s}).(*pgxpool.Conn)
	if !ok {
		return errors.New("event-scheduler: bootstrap checkpoint requires a cycle lease")
	}
	encoded, err := normalizeCursor(cursor)
	if err != nil {
		return err
	}
	_, err = conn.Exec(ctx, `
INSERT INTO fillwire_scheduler.checkpoints (source, cursor)
VALUES ($1, $2::jsonb)
ON CONFLICT (source) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = now()`, source, encoded)
	if err != nil {
		return errors.New("event-scheduler: bootstrap checkpoint write failed")
	}
	return nil
}

type cycleConnKey struct{ store *PGStore }

type cycleDB interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func (s *PGStore) cycleDB(ctx context.Context) cycleDB {
	if conn, ok := ctx.Value(cycleConnKey{s}).(*pgxpool.Conn); ok {
		return conn
	}
	return s.pool
}

// AcquireCycle pins the advisory lease and all checkpoint operations to one
// session. If that session is lost, a stale cycle cannot save on a new one.
func (s *PGStore) AcquireCycle(ctx context.Context, source string) (context.Context, func(), error) {
	conn, release, err := AcquireCycleSession(ctx, s.pool, "fillwire_scheduler.checkpoints/"+source)
	if err != nil || release == nil {
		return ctx, release, err
	}
	return context.WithValue(ctx, cycleConnKey{s}, conn), release, nil
}

// AcquireCycleSession leases and pins one PostgreSQL session. The caller
// must perform its protected operations on the returned connection.
func AcquireCycleSession(ctx context.Context, pool *pgxpool.Pool, key string) (*pgxpool.Conn, func(), error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, nil, err
	}
	var leased bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, key).Scan(&leased); err != nil {
		// A cancelled or lost response may have acquired the lock.
		closeCycleConn(conn)
		return nil, nil, err
	}
	if !leased {
		conn.Release()
		return nil, nil, nil
	}
	return conn, func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var unlocked bool
		err := conn.QueryRow(unlockCtx, `SELECT pg_advisory_unlock(hashtextextended($1, 0))`, key).Scan(&unlocked)
		if err != nil || !unlocked {
			closeCycleConn(conn)
			return
		}
		conn.Release()
	}, nil
}

func closeCycleConn(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = conn.Hijack().Close(ctx)
}
