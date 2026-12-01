package krdisclosure

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"golang.org/x/crypto/blake2b"

	"github.com/mgh3326/fillwire/internal/recording"
)

const writerRole = "at_marketdata_writer"

// Columns are the insert columns, in InsertSQL order. Every other
// market_events column takes its default (id, event_uuid, created_at,
// updated_at) or NULL, as in auto_trader's insert of the same row.
var Columns = []string{
	"category", "market", "country", "symbol", "company_name", "title", "event_date",
	"published_date", "published_precision", "group_key", "source_timezone", "time_hint",
	"status", "source", "source_event_id", "source_url", "raw_payload_json", "first_received_at",
}

// InsertSQL keeps the first row for a provider key and never updates one.
const InsertSQL = `INSERT INTO public.market_events (category, market, country, symbol, company_name, title, event_date, published_date, published_precision, group_key, source_timezone, time_hint, status, source, source_event_id, source_url, raw_payload_json, first_received_at)
VALUES ($1, $2, $3, $4, $5, $6, $7::date, $8::date, $9, $10, $11, $12, $13, $14, $15, $16, $17::jsonb, $18)
ON CONFLICT (source, category, market, source_event_id) WHERE source_event_id IS NOT NULL DO NOTHING`

// The receipt number is the DART identity across categories (auto_trader hk
// 6408), so presence is checked on (source, source_event_id) only.
const (
	existingSQL = `SELECT source_event_id FROM public.market_events WHERE source = 'dart' AND source_event_id = ANY($1)`
	presentSQL  = `SELECT EXISTS (SELECT 1 FROM public.market_events WHERE source = 'dart' AND source_event_id = $1)`
	lockSQL     = `SELECT pg_advisory_xact_lock($1)`
)

// identityLock is the advisory lock key auto_trader
// MarketEventsRepository._align_dart_identity takes for one receipt:
// blake2b(digest_size=8) of "dart-identity\0<rcept_no>", big-endian signed.
// Holding the same lock serializes this insert with that path.
func identityLock(receipt string) int64 {
	h, _ := blake2b.New(8, nil)
	h.Write([]byte("dart-identity\x00" + receipt))
	return int64(binary.BigEndian.Uint64(h.Sum(nil)))
}

func insertArgs(ev Event) ([]any, error) {
	raw, err := json.Marshal(ev.RawPayload)
	if err != nil {
		return nil, errors.New("encode raw payload")
	}
	return []any{
		ev.Category, ev.Market, ev.Country, ev.Symbol, ev.CompanyName, ev.Title, ev.EventDate,
		ev.PublishedDate, ev.PublishedPrecision, ev.GroupKey, ev.SourceTimezone, ev.TimeHint,
		ev.Status, ev.Source, ev.SourceEventID, ev.SourceURL, string(raw), ev.FirstReceivedAt,
	}, nil
}

type pgSink struct{ db *sql.DB }

func openDB(dsn string) (*sql.DB, error) {
	if dsn == "" {
		return nil, errors.New("PostgreSQL DSN is required")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL DSN")
	}
	cfg.ConnectTimeout = 5 * time.Second
	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(1)
	return db, nil
}

func checkWriterRole(ctx context.Context, db *sql.DB) error {
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var inherits bool
	err := db.QueryRowContext(ctx,
		"SELECT pg_has_role(current_user, oid, 'USAGE') AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) FROM pg_roles WHERE rolname = $1",
		writerRole).Scan(&inherits)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !inherits {
		return fmt.Errorf("PostgreSQL login must inherit %s", writerRole)
	}
	if err != nil {
		return dbError("check market-data writer role", err)
	}
	return nil
}

func (s pgSink) existing(ctx context.Context, receipts []string) (map[string]bool, error) {
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	rows, err := s.db.QueryContext(ctx, existingSQL, receipts)
	if err != nil {
		return nil, dbError("read stored DART receipts", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var no string
		if err := rows.Scan(&no); err != nil {
			return nil, dbError("read stored DART receipts", err)
		}
		out[no] = true
	}
	if err := rows.Err(); err != nil {
		return nil, dbError("read stored DART receipts", err)
	}
	return out, nil
}

// write inserts one filing unless any DART row already holds its receipt
// number. It never updates a row: auto_trader's daily run owns later changes.
func (s pgSink) write(ctx context.Context, ev Event) (bool, error) {
	args, err := insertArgs(ev)
	if err != nil {
		return false, err
	}
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, dbError("begin DART insert", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, lockSQL, identityLock(ev.SourceEventID)); err != nil {
		return false, dbError("lock DART receipt", err)
	}
	var present bool
	if err := tx.QueryRowContext(ctx, presentSQL, ev.SourceEventID).Scan(&present); err != nil {
		return false, dbError("check DART receipt", err)
	}
	if present {
		return false, nil
	}
	res, err := tx.ExecContext(ctx, InsertSQL, args...)
	if err != nil {
		return false, dbError("insert DART filing", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, dbError("insert DART filing", err)
	}
	if err := tx.Commit(); err != nil {
		return false, dbError("commit DART insert", err)
	}
	return n == 1, nil
}

func dbError(op string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("%s: SQLSTATE %s", op, pgErr.Code)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: %w", op, err)
	}
	return errors.New(op + " failed")
}

// logSink is the dry mode: one log line per filing, no store.
type logSink struct{ logger *slog.Logger }

func (logSink) existing(context.Context, []string) (map[string]bool, error) { return nil, nil }

func (s logSink) write(_ context.Context, ev Event) (bool, error) {
	s.logger.Info("new DART filing", "rcept_no", ev.SourceEventID, "symbol", ev.Symbol,
		"rcept_dt", ev.RawPayload["rcept_dt"], "title", ev.Title, "first_received_at", ev.FirstReceivedAt)
	return true, nil
}

// shadowSink appends each insert row to a JSONL file.
type shadowSink struct{ file *recording.JSONLFile }

func (shadowSink) existing(context.Context, []string) (map[string]bool, error) { return nil, nil }

func (s shadowSink) write(_ context.Context, ev Event) (bool, error) {
	if err := s.file.Append(ev); err != nil {
		return false, err
	}
	return true, nil
}
