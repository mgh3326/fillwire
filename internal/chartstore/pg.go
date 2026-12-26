// Package chartstore is the database side of the chart read-through API: it
// reads the market-data tables auto_trader owns and, in write mode, inserts
// filled bars under the writer contract (decision/2026-11-30/
// at-market-data-to-fillwire §3): final bars only, INSERT ... ON CONFLICT DO
// NOTHING (never UPDATE or DELETE), first receipt preserved, the source
// recorded, one venue per row.
//
// Table shapes mirror auto_trader's writers until the hk 7488 contract and
// schema snapshot land:
//
//   - public.crypto_candles_1m (app/services/minute_candles/repository.py
//     insert_rows): key (instrument_id, time); first receipt is
//     source_event_at; ingested_at is the table default.
//   - public.crypto_candles_1d (app/services/daily_candles/repository.py
//     _build_insert_sql): key (instrument_id, time); ingested_at and
//     first_received_at are statement_timestamp().
//   - public.crypto_instruments: (venue, product 'spot', venue_symbol) resolves
//     instrument_id. A missing Upbit KRW- instrument is seeded with ON
//     CONFLICT DO NOTHING as both Python writers do; any other Upbit quote
//     fails closed, as the daily repository does. Binance spot is lookup-only
//     (writer contract: "For Binance and other lookup-only writer paths,
//     report and skip unresolvable identity"): a missing instrument is never
//     seeded, the write is refused with ErrInstrumentUnresolved, and the
//     response carries it as write_error while the fetched bars are still
//     answered.
//   - public.upbit_minute_collection_coverage (read only): walked minute
//     ranges the Python collector certified, read as no-trade evidence.
package chartstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Querier is the subset of pgxpool.Pool the store uses.
type Querier interface {
	queryer
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
}

// queryer runs a statement on the pool or inside a transaction.
type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// snapshotRead is the transaction a 1m read runs in: the candles and the
// coverage receipts must come from one snapshot. The Python collector commits a
// walk's candles and its coverage receipt together; read in two snapshots, a
// commit between them shows the receipt without its candles, and traded minutes
// would read as no_trade.
var snapshotRead = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

// table describes one market-data table the store serves.
type table struct {
	name string
	// venue is the crypto_instruments venue of the series' rows.
	venue string
	// receivedColumn is the stored first-receipt column.
	receivedColumn string
	// coverage reads public.upbit_minute_collection_coverage.
	coverage bool
	// insert builds the insert for one batch.
	insert func(instrumentID int64, bars []chartapi.Bar) (string, []any)
}

var tables = map[string]table{
	"crypto|upbit|1m":   {name: "public.crypto_candles_1m", venue: "upbit", receivedColumn: "source_event_at", coverage: true, insert: insertMinuteSQL},
	"crypto|upbit|1d":   {name: "public.crypto_candles_1d", venue: "upbit", receivedColumn: "first_received_at", insert: insertDaySQL},
	"crypto|binance|1m": {name: "public.crypto_candles_1m", venue: "binance", receivedColumn: "source_event_at", insert: insertMinuteSQL},
	"crypto|binance|1d": {name: "public.crypto_candles_1d", venue: "binance", receivedColumn: "first_received_at", insert: insertDaySQL},
}

func lookup(s chartapi.Series) (table, error) {
	t, ok := tables[s.Market+"|"+s.Venue+"|"+string(s.Interval)]
	if !ok {
		return table{}, fmt.Errorf("chartstore: no table for %s", s.Key())
	}
	return t, nil
}

// PG reads (and, as a Writer, inserts into) Postgres.
type PG struct {
	db     Querier
	logger *slog.Logger

	coverageOnce sync.Once
	coverageOff  atomic.Bool
	mu           sync.Mutex
	instruments  map[string]int64
}

// Open connects with the DSN. The pool is small: the API is a read-through
// side path, not a bulk loader.
func Open(ctx context.Context, dsn string, logger *slog.Logger) (*PG, *pgxpool.Pool, error) {
	cfg, err := dbconn.ParsePool(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return nil, nil, errors.New("chartstore: the DSN does not parse")
	}
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("chartstore: connect: %w", err)
	}
	return NewPG(pool, logger), pool, nil
}

// NewPG wraps a querier.
func NewPG(db Querier, logger *slog.Logger) *PG {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &PG{db: db, logger: logger, instruments: make(map[string]int64)}
}

// readSQL is the stored-bar read for a table.
func readSQL(t table) string {
	return `SELECT c.time, c.open::text, c.high::text, c.low::text, c.close::text,
       c.base_volume::text, c.quote_volume::text, c.source, c.` + t.receivedColumn + `, c.is_closed
FROM ` + t.name + ` AS c
JOIN public.crypto_instruments AS i ON i.id = c.instrument_id
WHERE i.venue = $4 AND i.product = 'spot' AND i.venue_symbol = $1
  AND c.time >= $2 AND c.time < $3
ORDER BY c.time`
}

const coverageSQL = `SELECT covered_from, covered_until
FROM public.upbit_minute_collection_coverage
WHERE market = $1 AND covered_until > $2 AND covered_from < $3`

// Read returns the stored bars in r and, for 1m, the certified no-trade
// ranges, both from one snapshot.
func (p *PG) Read(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
	if et, ok := equityLookup(s); ok {
		bars, err := readEquity(ctx, p.db, et, s.Symbol, r)
		return chartapi.StoredRead{Bars: bars}, err
	}
	if s.Market == "us" {
		return p.readUS(ctx, s, r)
	}
	t, err := lookup(s)
	if err != nil {
		return chartapi.StoredRead{}, err
	}
	if !t.coverage || p.coverageOff.Load() {
		bars, err := readBars(ctx, p.db, t, s.Symbol, r)
		return chartapi.StoredRead{Bars: bars}, err
	}
	tx, err := p.db.BeginTx(ctx, snapshotRead)
	if err != nil {
		return chartapi.StoredRead{}, fmt.Errorf("chartstore: begin read: %w", err)
	}
	// Read-only: nothing to commit.
	defer rollbackRead(ctx, tx)
	bars, err := readBars(ctx, tx, t, s.Symbol, r)
	if err != nil {
		return chartapi.StoredRead{}, err
	}
	// Coverage is read last, in the same snapshot as the candles. A refused
	// grant aborts the transaction, but the candles were already read.
	ranges, err := p.coverage(ctx, tx, s.Symbol, r)
	if err != nil {
		return chartapi.StoredRead{}, err
	}
	return chartapi.StoredRead{Bars: bars, NoTrade: ranges}, nil
}

// rollbackLimit bounds the cleanup of a read-only transaction: the read's
// result is already decided, and a stalled database must not hold a pool
// connection past the request. A var so the test can shorten it.
var rollbackLimit = 2 * time.Second

// rollbackRead ends a read-only transaction. The context keeps the request's
// values but not its cancellation, so a cancelled request still gets its
// rollback, capped at rollbackLimit. The error is ignored: the read's result is
// decided before the rollback runs.
func rollbackRead(ctx context.Context, tx pgx.Tx) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackLimit)
	defer cancel()
	_ = tx.Rollback(rctx)
}

func readBars(ctx context.Context, q queryer, t table, symbol string, r chartapi.Range) ([]chartapi.Bar, error) {
	return readBarRows(ctx, q, t.name, readSQL(t), symbol, r.From, r.Until, t.venue)
}

func readBarRows(ctx context.Context, q queryer, table, sql string, args ...any) ([]chartapi.Bar, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("chartstore: read %s: %w", table, err)
	}
	defer rows.Close()
	var out []chartapi.Bar
	for rows.Next() {
		var (
			bar      chartapi.Bar
			value    *string
			received *time.Time
		)
		if err := rows.Scan(&bar.Time, &bar.Open, &bar.High, &bar.Low, &bar.Close, &bar.Volume, &value, &bar.Source, &received, &bar.Closed); err != nil {
			return nil, fmt.Errorf("chartstore: scan %s: %w", table, err)
		}
		bar.Time = bar.Time.UTC()
		if value != nil {
			bar.Value = *value
		}
		if received != nil {
			bar.FirstReceivedAt = received.UTC()
		}
		out = append(out, bar)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("chartstore: read %s: %w", table, err)
	}
	return out, nil
}

// coverage reads the Python collector's certified ranges. A role without
// SELECT on that table (the hk 7488 grant leaves it out) or a schema without
// it reads as "no coverage": the API then fetches those minutes itself.
func (p *PG) coverage(ctx context.Context, q queryer, market string, r chartapi.Range) ([]chartapi.Range, error) {
	rows, err := q.Query(ctx, coverageSQL, market, r.From, r.Until)
	if err == nil {
		defer rows.Close()
		var out []chartapi.Range
		for rows.Next() {
			var c chartapi.Range
			if err = rows.Scan(&c.From, &c.Until); err != nil {
				break
			}
			out = append(out, chartapi.Range{From: c.From.UTC(), Until: c.Until.UTC()})
		}
		if err == nil {
			err = rows.Err()
		}
		if err == nil {
			return out, nil
		}
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "42501" || pgErr.Code == "42P01") {
		p.coverageOnce.Do(func() {
			p.logger.Warn("chart store: coverage table not readable; minutes without a stored bar are fetched", "sqlstate", pgErr.Code)
			p.coverageOff.Store(true)
		})
		return nil, nil
	}
	return nil, fmt.Errorf("chartstore: read coverage: %w", err)
}

// DBWriter inserts filled bars (write mode).
type DBWriter struct {
	PG *PG
	// Calendar labels KR minutes with their session segment; KR minute writes
	// are refused without it.
	// US minute writes (us.go) read it the same way.
	Calendar *marketminute.Calendar
	// Now is the writer clock for receipt checks and batch ids; nil is time.Now.
	Now func() time.Time
}

// Mode is write.
func (w DBWriter) Mode() chartapi.WriteMode { return chartapi.WriteDB }

// Write inserts bars with ON CONFLICT DO NOTHING and returns how many rows it
// inserted.
func (w DBWriter) Write(ctx context.Context, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	if len(bars) == 0 {
		return 0, nil
	}
	if et, ok := equityLookup(s); ok {
		return w.writeEquity(ctx, et, s, bars)
	}
	if s.Market == "us" {
		return w.writeUS(ctx, s, bars)
	}
	t, err := lookup(s)
	if err != nil {
		return 0, err
	}
	for _, b := range bars {
		if err := CheckBar(b); err != nil {
			return 0, err
		}
	}
	id, err := w.PG.instrumentID(ctx, t.venue, s.Symbol)
	if err != nil {
		return 0, err
	}
	sql, args := t.insert(id, bars)
	rows, err := w.PG.db.Query(ctx, sql, args...)
	if err != nil {
		return 0, fmt.Errorf("chartstore: insert %s: %w", t.name, err)
	}
	inserted := 0
	for rows.Next() {
		inserted++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("chartstore: insert %s: %w", t.name, err)
	}
	return inserted, nil
}

// CheckBar refuses a bar the contract does not allow: not closed, no first
// receipt, no source, or a value that is not decimal text.
func CheckBar(b chartapi.Bar) error {
	if !b.Closed || b.Source == "" || b.FirstReceivedAt.IsZero() || b.Time.IsZero() {
		return fmt.Errorf("chartstore: bar %s is not a closed, sourced, received bar", b.Time.Format(time.RFC3339))
	}
	for _, v := range []string{b.Open, b.High, b.Low, b.Close, b.Volume} {
		if !chartapi.ValidDecimal(v) {
			return fmt.Errorf("chartstore: bar %s has a non-decimal value", b.Time.Format(time.RFC3339))
		}
	}
	if b.Value != "" && !chartapi.ValidDecimal(b.Value) {
		return fmt.Errorf("chartstore: bar %s has a non-decimal value", b.Time.Format(time.RFC3339))
	}
	return nil
}

const (
	selectInstrumentSQL = `SELECT id FROM public.crypto_instruments WHERE venue = $1 AND product = 'spot' AND venue_symbol = $2`
	seedInstrumentSQL   = `INSERT INTO public.crypto_instruments (venue, product, venue_symbol, base_asset, quote_asset, status)
VALUES ('upbit', 'spot', $1, $2, 'KRW', 'active')
ON CONFLICT (venue, product, venue_symbol) DO NOTHING`
)

// ErrInstrumentUnresolved marks a lookup-only venue whose crypto_instruments
// row does not exist: auto_trader owns that row, so the writer reports it and
// writes nothing.
var ErrInstrumentUnresolved = errors.New("chartstore: no crypto_instruments row")

func (p *PG) instrumentID(ctx context.Context, venue, symbol string) (int64, error) {
	cacheKey := venue + "|" + symbol
	p.mu.Lock()
	id, ok := p.instruments[cacheKey]
	p.mu.Unlock()
	if ok {
		return id, nil
	}
	err := p.db.QueryRow(ctx, selectInstrumentSQL, venue, symbol).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		if venue != "upbit" {
			return 0, fmt.Errorf("%w for %s spot %s; auto_trader seeds it, this writer only looks it up", ErrInstrumentUnresolved, venue, symbol)
		}
		base, isKRW := strings.CutPrefix(symbol, "KRW-")
		if !isKRW {
			return 0, fmt.Errorf("chartstore: no crypto_instruments row for upbit %s; seed the instrument before writing candles", symbol)
		}
		rows, qerr := p.db.Query(ctx, seedInstrumentSQL, symbol, base)
		if qerr != nil {
			return 0, fmt.Errorf("chartstore: seed instrument: %w", qerr)
		}
		rows.Close()
		if qerr = rows.Err(); qerr != nil {
			return 0, fmt.Errorf("chartstore: seed instrument: %w", qerr)
		}
		err = p.db.QueryRow(ctx, selectInstrumentSQL, venue, symbol).Scan(&id)
	}
	if err != nil {
		return 0, fmt.Errorf("chartstore: resolve instrument: %w", err)
	}
	p.mu.Lock()
	p.instruments[cacheKey] = id
	p.mu.Unlock()
	return id, nil
}

// insertMinuteSQL mirrors MinuteCandlesRepository.insert_rows: the same
// columns (trade_count, vwap and taker columns stay NULL), is_closed TRUE,
// source_event_at = first receipt, ON CONFLICT (instrument_id, time) DO
// NOTHING RETURNING time.
func insertMinuteSQL(instrumentID int64, bars []chartapi.Bar) (string, []any) {
	var b strings.Builder
	b.WriteString("INSERT INTO public.crypto_candles_1m (instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source, source_event_at) VALUES ")
	args := []any{instrumentID}
	for i, bar := range bars {
		if i > 0 {
			b.WriteString(", ")
		}
		n := len(args)
		fmt.Fprintf(&b, "($1, $%d, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, TRUE, $%d, $%d)",
			n+1, n+2, n+3, n+4, n+5, n+6, n+7, n+8, n+9)
		args = append(args, bar.Time.UTC(), bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, nullable(bar.Value), bar.Source, bar.FirstReceivedAt.UTC())
	}
	b.WriteString(" ON CONFLICT (instrument_id, time) DO NOTHING RETURNING time")
	return b.String(), args
}

// insertDaySQL mirrors DailyCandlesRepository's insert statement for crypto:
// ingested_at and first_received_at are statement_timestamp(), ON CONFLICT
// (instrument_id, time) DO NOTHING. Its revision statement is an UPDATE, which
// the writer role does not hold, so a changed stored bar is left alone.
func insertDaySQL(instrumentID int64, bars []chartapi.Bar) (string, []any) {
	var b strings.Builder
	b.WriteString("INSERT INTO public.crypto_candles_1d (instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source, ingested_at, first_received_at) VALUES ")
	args := []any{instrumentID}
	for i, bar := range bars {
		if i > 0 {
			b.WriteString(", ")
		}
		n := len(args)
		fmt.Fprintf(&b, "($1, $%d, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, $%d::numeric, TRUE, $%d, statement_timestamp(), statement_timestamp())",
			n+1, n+2, n+3, n+4, n+5, n+6, n+7, n+8)
		args = append(args, bar.Time.UTC(), bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, nullable(bar.Value), bar.Source)
	}
	b.WriteString(" ON CONFLICT (instrument_id, time) DO NOTHING RETURNING time")
	return b.String(), args
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}
