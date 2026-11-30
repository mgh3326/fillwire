package binancebars

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// WriterRole is the auto_trader role (hk 7488) the DSN's login must belong to.
const WriterRole = "at_marketdata_writer"

// Querier is the database surface this package uses. Every statement it runs
// is one of the constants below: SELECT, or INSERT ... ON CONFLICT DO NOTHING.
type Querier interface {
	// Query runs sql and calls row once per result row with a scan function.
	Query(ctx context.Context, sql string, args []any, row func(scan func(dest ...any) error) error) error
}

const (
	// has_table_privilege misses column-level grants, so UPDATE is checked
	// with has_any_column_privilege; TRUNCATE erases rows without UPDATE or
	// DELETE and is refused too.
	sqlRoleCheck = `SELECT pg_has_role(current_user, '` + WriterRole + `', 'MEMBER'),
       has_table_privilege('public.crypto_candles_1m', 'INSERT'),
       has_any_column_privilege('public.crypto_candles_1m', 'UPDATE')
         OR has_table_privilege('public.crypto_candles_1m', 'DELETE')
         OR has_table_privilege('public.crypto_candles_1m', 'TRUNCATE')`

	sqlInstruments = `SELECT id, venue_symbol FROM public.crypto_instruments
WHERE venue = 'binance' AND product = $1 AND venue_symbol = ANY($2::text[])`

	sqlStoredMinutes = `SELECT time FROM public.crypto_candles_1m
WHERE instrument_id = $1 AND time >= $2 AND time < $3`

	sqlWatchlist = `SELECT symbol FROM public.operator_watchlist_current WHERE market = 'binance'`

	sqlRefRows = `SELECT time, open::text, high::text, low::text, close::text, base_volume::text,
       quote_volume::text, trade_count, source, ingested_at
FROM public.crypto_candles_1m
WHERE instrument_id = $1 AND time >= $2 AND time < $3 AND (cardinality($4::text[]) = 0 OR source = ANY($4::text[]))
ORDER BY time`
)

// insertColumns mirrors MinuteCandlesRepository.insert_rows minus the columns
// the Python ingester always leaves NULL (vwap, taker_buy_*); ingested_at is
// left to the server default, so the first insert's time is kept for good.
var insertColumns = []string{
	"instrument_id", "time", "open", "high", "low", "close",
	"base_volume", "quote_volume", "trade_count", "is_closed", "source", "source_event_at",
}

// insertSQL builds one multi-row INSERT ... ON CONFLICT DO NOTHING RETURNING.
// Decimals go in as text and are cast, so Binance's exact strings reach the
// numeric columns unchanged.
func insertSQL(rows int) string {
	var b strings.Builder
	b.WriteString("INSERT INTO public.crypto_candles_1m (")
	b.WriteString(strings.Join(insertColumns, ", "))
	b.WriteString(") VALUES ")
	n := 1
	for r := 0; r < rows; r++ {
		if r > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "($%d, $%d, ", n, n+1)
		for i := 0; i < 6; i++ {
			fmt.Fprintf(&b, "CAST($%d::text AS numeric), ", n+2+i)
		}
		fmt.Fprintf(&b, "$%d, TRUE, $%d, $%d)", n+8, n+9, n+10)
		n += 11
	}
	b.WriteString(" ON CONFLICT (instrument_id, time) DO NOTHING RETURNING time")
	return b.String()
}

// insertBatch keeps one statement well under PostgreSQL's 65535 bind cap.
const insertBatch = 500

// CheckWriterRole refuses a DSN whose login is not a member of WriterRole,
// cannot INSERT, or could UPDATE or DELETE the candle table: the writer must
// run with the insert-only role and nothing broader.
func CheckWriterRole(ctx context.Context, q Querier) error {
	var member, insert, mutate bool
	err := q.Query(ctx, sqlRoleCheck, nil, func(scan func(...any) error) error {
		return scan(&member, &insert, &mutate)
	})
	if err != nil {
		return fmt.Errorf("binancebars: role check failed: %w", err)
	}
	switch {
	case !member:
		return fmt.Errorf("binancebars: DSN login is not a member of %s", WriterRole)
	case !insert:
		return errors.New("binancebars: DSN login cannot INSERT into public.crypto_candles_1m")
	case mutate:
		return errors.New("binancebars: DSN login can UPDATE, DELETE or TRUNCATE public.crypto_candles_1m; use the insert-only writer login")
	}
	return nil
}

// Instruments maps one venue's symbols to crypto_instruments.id. Symbols
// without a row are returned in missing; the writer skips them, as the Python
// ingester does, and never creates instrument rows.
func Instruments(ctx context.Context, q Querier, venue Venue, symbols []string) (ids map[string]int64, missing []string, err error) {
	ids = make(map[string]int64, len(symbols))
	err = q.Query(ctx, sqlInstruments, []any{venue.Product(), symbols}, func(scan func(...any) error) error {
		var id int64
		var symbol string
		if err := scan(&id, &symbol); err != nil {
			return err
		}
		ids[symbol] = id
		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("binancebars: instrument lookup failed: %w", err)
	}
	for _, s := range symbols {
		if _, ok := ids[s]; !ok {
			missing = append(missing, s)
		}
	}
	return ids, missing, nil
}

// StoredMinutes lists an instrument's stored bar starts in [from, to), from
// any source, so a restart can fill every hole in the window, not only the
// minutes after the newest row.
func StoredMinutes(ctx context.Context, q Querier, instrumentID int64, from, to time.Time) ([]time.Time, error) {
	var out []time.Time
	err := q.Query(ctx, sqlStoredMinutes, []any{instrumentID, from.UTC(), to.UTC()}, func(scan func(...any) error) error {
		var t time.Time
		if err := scan(&t); err != nil {
			return err
		}
		out = append(out, t.UTC())
		return nil
	})
	return out, err
}

// WatchlistSymbols reads the operator watchlist's binance (spot) symbols.
func WatchlistSymbols(ctx context.Context, q Querier) ([]string, error) {
	var out []string
	err := q.Query(ctx, sqlWatchlist, nil, func(scan func(...any) error) error {
		var s string
		if err := scan(&s); err != nil {
			return err
		}
		out = append(out, s)
		return nil
	})
	return out, err
}

// PGSink inserts bars into public.crypto_candles_1m. ids holds one map per
// venue, so a spot bar can only resolve to a spot instrument.
type PGSink struct {
	q       Querier
	ids     map[Venue]map[string]int64
	skipped atomic.Int64
}

// NewPGSink takes the resolved instrument ids per venue.
func NewPGSink(q Querier, ids map[Venue]map[string]int64) *PGSink {
	return &PGSink{q: q, ids: ids}
}

// Skipped counts bars dropped for want of an instrument row.
func (s *PGSink) Skipped() int64 { return s.skipped.Load() }

// Write implements Sink.
func (s *PGSink) Write(ctx context.Context, bars []Bar) (int, error) {
	args := make([]any, 0, insertBatch*11)
	rows, written := 0, 0
	flush := func() error {
		if rows == 0 {
			return nil
		}
		err := s.q.Query(ctx, insertSQL(rows), args, func(func(...any) error) error {
			written++
			return nil
		})
		args, rows = args[:0], 0
		return err
	}
	for _, b := range bars {
		id, ok := s.ids[b.Venue][b.Symbol]
		if !ok {
			s.skipped.Add(1)
			continue
		}
		args = append(args, id, b.OpenTime.UTC(), b.Open, b.High, b.Low, b.Close,
			b.BaseVolume, b.QuoteVolume, b.TradeCount, b.Source, b.CloseTime.UTC())
		rows++
		if rows == insertBatch {
			if err := flush(); err != nil {
				return written, fmt.Errorf("binancebars: insert failed: %w", err)
			}
		}
	}
	if err := flush(); err != nil {
		return written, fmt.Errorf("binancebars: insert failed: %w", err)
	}
	return written, nil
}

// PoolQuerier adapts a pgx pool to Querier.
type PoolQuerier struct{ Pool *pgxpool.Pool }

// Query implements Querier.
func (p PoolQuerier) Query(ctx context.Context, sql string, args []any, row func(func(...any) error) error) error {
	rows, err := p.Pool.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := row(rows.Scan); err != nil {
			return err
		}
	}
	return rows.Err()
}
