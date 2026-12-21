package krtradingflags

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	upsertChunkSize = 1000
	upsertColumns   = 8
	cleanupTimeout  = 5 * time.Second
)

// WriteStats reports one guarded write, as auto_trader store.WriteStats does.
// Guarded is the number of observations the SQL guard kept out (older
// observed_at, or unmapped over a mapped state).
type WriteStats struct {
	Attempted int `json:"attempted"`
	Written   int `json:"written"`
	Guarded   int `json:"guarded"`
}

// Writer applies guarded upserts of the KR trading flag rows.
type Writer interface {
	Upsert(ctx context.Context, rows []Row) (WriteStats, error)
}

// PGStore is the only writer of public.kr_symbol_trading_flags. Every
// connection must run as the at_marketdata_writer role (krmovers.OpenPG).
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore wraps a pool whose connections already assumed the writer role.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// UpsertSQL is the guarded upsert for count rows, mirroring auto_trader
// store.upsert_flag_observations:
//
//   - a newer observation (observed_at at or after the stored one) replaces
//     the stored state for that (symbol, category);
//   - an older observation never replaces a newer one;
//   - an unmapped observation never replaces a mapped state;
//   - updated_at is set to now() on update (and by the column default on
//     insert).
func UpsertSQL(count int) string {
	var values strings.Builder
	arg := 1
	for row := 0; row < count; row++ {
		if row > 0 {
			values.WriteString(", ")
		}
		fmt.Fprintf(&values, "($%d::text, $%d::text, $%d::text, $%d::text, $%d::text, $%d::text::date, $%d::text, $%d::timestamptz)",
			arg, arg+1, arg+2, arg+3, arg+4, arg+5, arg+6, arg+7)
		arg += upsertColumns
	}
	return `INSERT INTO public.kr_symbol_trading_flags
  (symbol, category, state, raw_code, reason_code, effective_date, source, observed_at)
VALUES ` + values.String() + `
ON CONFLICT (symbol, category) DO UPDATE SET
  state = EXCLUDED.state,
  raw_code = EXCLUDED.raw_code,
  reason_code = EXCLUDED.reason_code,
  effective_date = EXCLUDED.effective_date,
  source = EXCLUDED.source,
  observed_at = EXCLUDED.observed_at,
  updated_at = now()
WHERE public.kr_symbol_trading_flags.observed_at <= EXCLUDED.observed_at
  AND (EXCLUDED.state <> 'unmapped' OR public.kr_symbol_trading_flags.state = 'unmapped')`
}

func nullableText(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func upsertArgs(rows []Row) []any {
	args := make([]any, 0, len(rows)*upsertColumns)
	for _, row := range rows {
		args = append(args, row.Symbol, row.Category, row.State, nullableText(row.RawCode),
			nullableText(row.ReasonCode), nullableText(row.EffectiveDate), row.Source, row.ObservedAt.UTC())
	}
	return args
}

// Upsert applies all rows in one transaction. Validation runs before any
// database call; any error rolls the whole batch back.
func (s *PGStore) Upsert(ctx context.Context, rows []Row) (WriteStats, error) {
	if err := ValidateRows(rows); err != nil {
		return WriteStats{}, err
	}
	if len(rows) == 0 {
		return WriteStats{}, nil
	}
	if s == nil || s.pool == nil {
		return WriteStats{}, storeError("writer has no database")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return WriteStats{}, storeError("begin transaction failed")
	}
	committed := false
	defer func() {
		if !committed {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
			_ = tx.Rollback(cleanup)
			cancel()
		}
	}()
	written := 0
	for start := 0; start < len(rows); start += upsertChunkSize {
		end := start + upsertChunkSize
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]
		tag, err := tx.Exec(ctx, UpsertSQL(len(chunk)), upsertArgs(chunk)...)
		if err != nil {
			return WriteStats{}, storeError("flag upsert failed")
		}
		written += int(tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return WriteStats{}, storeError("commit failed")
	}
	committed = true
	return WriteStats{Attempted: len(rows), Written: written, Guarded: len(rows) - written}, nil
}
