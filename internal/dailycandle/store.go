package dailycandle

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/dbconn"
)

// WriteResult classifies every bar of one insert.
type WriteResult struct {
	// Inserted bars were new; their ingested_at and first_received_at are
	// the statement time.
	Inserted int `json:"inserted"`
	// Same bars already existed with equal values and source.
	Same int `json:"existing_same"`
	// Differs bars already existed with other values or source. The writer
	// keeps the stored bar (no UPDATE grant).
	Differs int `json:"existing_differs"`
	// InstrumentsSeeded counts the crypto_instruments rows this run created
	// (Upbit KRW targets without a row, seeded before their first bars).
	InstrumentsSeeded int `json:"instruments_seeded"`
	// PythonWouldChange is the subset of Differs that the Python writer's
	// source precedence would have replaced (and logged as a revision).
	PythonWouldChange int `json:"python_would_change"`
	// Unseen bars hit a conflict with a row committed after this
	// statement's snapshot (a concurrent writer); their stored values were
	// not compared.
	Unseen int `json:"existing_unseen"`
	// DifferingDates lists the dates of Differs, for the run log.
	DifferingDates []string `json:"differing_dates,omitempty"`
}

func (w *WriteResult) add(other WriteResult) {
	w.Inserted += other.Inserted
	w.Same += other.Same
	w.Differs += other.Differs
	w.PythonWouldChange += other.PythonWouldChange
	w.Unseen += other.Unseen
}

// StoredBar is a row read back for the compare tool.
type StoredBar struct {
	Bar
	IngestedAt      time.Time  `json:"ingested_at"`
	FirstReceivedAt *time.Time `json:"first_received_at"`
	// Closed is crypto_candles_1d.is_closed; KR and US rows are always
	// closed (nil means closed).
	Closed *bool `json:"is_closed,omitempty"`
}

// IsClosed reports whether the stored row is a closed bar.
func (s StoredBar) IsClosed() bool { return s.Closed == nil || *s.Closed }

// Store is the database boundary.
type Store interface {
	Universe(ctx context.Context, market Market) ([]Target, error)
	CryptoInstruments(ctx context.Context, symbols []string) (map[string]int64, error)
	// USDMInstrument seeds and resolves a Binance USD-M instrument.
	USDMInstrument(ctx context.Context, symbol, baseAsset string) (int64, error)
	// UpbitInstrument seeds and resolves an Upbit KRW spot instrument; created
	// reports whether this call inserted the row.
	UpbitInstrument(ctx context.Context, symbol, baseAsset string) (id int64, created bool, err error)
	Insert(ctx context.Context, market Market, bars []Bar, instruments map[string]int64) (WriteResult, error)
	Rows(ctx context.Context, market Market, symbols []string, from, to string) ([]StoredBar, error)
	Close()
}

// IsJobWideDBFailure mirrors _is_job_wide_database_failure: a statement error
// the server reported (constraint, permission, bad value) stays local to one
// symbol; a connection, pool or protocol failure aborts the job.
func IsJobWideDBFailure(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// Class 08 is connection exception; 57P0x is admin shutdown.
		return strings.HasPrefix(pgErr.Code, "08") || strings.HasPrefix(pgErr.Code, "57P")
	}
	return !errors.Is(err, ErrNotSeeded)
}

// PGStore writes with the at_marketdata_writer role.
type PGStore struct {
	pool *pgxpool.Pool
}

// OpenPG connects with dsn. The DSN is never logged; errors carry no DSN.
func OpenPG(ctx context.Context, dsn string) (*PGStore, error) {
	config, err := dbconn.ParsePool(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return nil, errors.New("dailycandle: database DSN is invalid")
	}
	config.MaxConns = 4
	config.ConnConfig.RuntimeParams["application_name"] = "fillwire-daily-candles"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("dailycandle: database connection failed")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.New("dailycandle: database connection failed")
	}
	return &PGStore{pool: pool}, nil
}

// Close releases the pool.
func (s *PGStore) Close() { s.pool.Close() }

// Universe SQL, as _resolve_universe reads it.
const (
	universeKRSQL     = `SELECT symbol FROM public.kr_symbol_universe WHERE is_active = TRUE ORDER BY symbol`
	universeUSSQL     = `SELECT symbol, exchange FROM public.us_symbol_universe WHERE is_active = TRUE ORDER BY symbol`
	universeCryptoSQL = `SELECT market FROM public.upbit_symbol_universe WHERE is_active = TRUE AND quote_currency = 'KRW' ORDER BY market`
	instrumentsSQL    = `SELECT venue_symbol, id FROM public.crypto_instruments WHERE venue = 'upbit' AND product = 'spot' AND venue_symbol = ANY($1::text[])`
)

// The hk 7584 collector's _ensure_instrument, statement for statement
// (auto_trader app/services/candidate_scoring/usdm_daily.py): seed the
// identity with ON CONFLICT DO NOTHING (an existing row keeps its metadata),
// then read its id by the same key. $1 venue, $2 product, $3 venue_symbol,
// $4 base_asset. at_marketdata_writer holds SELECT and INSERT on
// crypto_instruments and USAGE on its id sequence (auto_trader hk 7488).
const (
	USDMVenue   = "binance"
	USDMProduct = "usdm_futures"

	usdmSeedSQL = `INSERT INTO public.crypto_instruments
    (venue, product, venue_symbol, base_asset, quote_asset, status)
VALUES ($1, $2, $3, $4, 'USDT', 'active')
ON CONFLICT (venue, product, venue_symbol) DO NOTHING`
	usdmInstrumentSQL = `SELECT id FROM public.crypto_instruments
WHERE venue = $1 AND product = $2 AND venue_symbol = $3`
)

// The Upbit seed: the row chartstore's seedInstrumentSQL writes for a KRW
// spot market (venue upbit, product spot, quote KRW, active). $1 venue_symbol
// (KRW-DIA), $2 base_asset (DIA). An existing row is left as it is.
const (
	upbitSeedSQL = `INSERT INTO public.crypto_instruments
    (venue, product, venue_symbol, base_asset, quote_asset, status)
VALUES ('upbit', 'spot', $1, $2, 'KRW', 'active')
ON CONFLICT (venue, product, venue_symbol) DO NOTHING`
	upbitInstrumentSQL = `SELECT id FROM public.crypto_instruments
WHERE venue = 'upbit' AND product = 'spot' AND venue_symbol = $1`
)

// Universe returns the active targets of market.
func (s *PGStore) Universe(ctx context.Context, market Market) ([]Target, error) {
	var targets []Target
	switch market {
	case MarketKR:
		rows, err := s.pool.Query(ctx, universeKRSQL)
		if err != nil {
			return nil, err
		}
		symbols, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		for _, symbol := range symbols {
			targets = append(targets, Target{Market: MarketKR, Symbol: symbol, Partition: PartitionKRX})
		}
	case MarketUS:
		rows, err := s.pool.Query(ctx, universeUSSQL)
		if err != nil {
			return nil, err
		}
		type pair struct {
			Symbol   string
			Exchange string
		}
		pairs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pair])
		if err != nil {
			return nil, err
		}
		for _, p := range pairs {
			targets = append(targets, Target{Market: MarketUS, Symbol: p.Symbol, Partition: p.Exchange})
		}
	case MarketBinanceUSDM:
		return nil, errors.New("dailycandle: binance-usdm has no database universe; it reads exchangeInfo")
	case MarketCrypto:
		rows, err := s.pool.Query(ctx, universeCryptoSQL)
		if err != nil {
			return nil, err
		}
		markets, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		for _, symbol := range markets {
			partition, err := UpbitPartition(symbol)
			if err != nil {
				return nil, err
			}
			targets = append(targets, Target{Market: MarketCrypto, Symbol: symbol, Partition: partition})
		}
	default:
		return nil, fmt.Errorf("dailycandle: unknown market")
	}
	return targets, nil
}

// CryptoInstruments resolves Upbit spot market codes to crypto_instruments.id.
// A missing market is absent from the map; the writer never seeds one.
func (s *PGStore) CryptoInstruments(ctx context.Context, symbols []string) (map[string]int64, error) {
	rows, err := s.pool.Query(ctx, instrumentsSQL, symbols)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var symbol string
		var id int64
		if err := rows.Scan(&symbol, &id); err != nil {
			return nil, err
		}
		out[symbol] = id
	}
	return out, rows.Err()
}

// USDMInstrument seeds the Binance USD-M instrument if it is missing and
// returns its id. A row that cannot be read back is a symbol failure.
func (s *PGStore) USDMInstrument(ctx context.Context, symbol, baseAsset string) (int64, error) {
	if _, err := s.pool.Exec(ctx, usdmSeedSQL, USDMVenue, USDMProduct, symbol, baseAsset); err != nil {
		return 0, err
	}
	var id int64
	err := s.pool.QueryRow(ctx, usdmInstrumentSQL, USDMVenue, USDMProduct, symbol).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotSeeded
	}
	return id, err
}

// UpbitInstrument seeds the Upbit KRW spot instrument if it is missing and
// returns its id. created is true only when the INSERT added the row (a
// conflict leaves 0 rows affected). A row that cannot be read back is
// ErrNotSeeded.
func (s *PGStore) UpbitInstrument(ctx context.Context, symbol, baseAsset string) (int64, bool, error) {
	tag, err := s.pool.Exec(ctx, upbitSeedSQL, symbol, baseAsset)
	if err != nil {
		return 0, false, err
	}
	created := tag.RowsAffected() == 1
	var id int64
	err = s.pool.QueryRow(ctx, upbitInstrumentSQL, symbol).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, created, ErrNotSeeded
	}
	return id, created, err
}

// Insert writes bars with INSERT ... ON CONFLICT DO NOTHING and classifies
// every bar against the row that existed before the statement.
func (s *PGStore) Insert(ctx context.Context, market Market, bars []Bar, instruments map[string]int64) (WriteResult, error) {
	if len(bars) == 0 {
		return WriteResult{}, nil
	}
	plan, ok := writePlans[market]
	if !ok {
		return WriteResult{}, fmt.Errorf("dailycandle: unknown market")
	}
	for _, bar := range bars {
		if bar.Market != market || bar.Symbol != bars[0].Symbol || bar.Partition != bars[0].Partition {
			return WriteResult{}, errors.New("dailycandle: one insert carries one symbol of one market")
		}
	}
	args, err := plan.args(bars, instruments)
	if err != nil {
		return WriteResult{}, err
	}
	rows, err := s.pool.Query(ctx, plan.insertSQL(), args...)
	if err != nil {
		return WriteResult{}, err
	}
	insertedDates, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return WriteResult{}, err
	}
	inserted := map[string]bool{}
	for _, date := range insertedDates {
		inserted[date] = true
	}
	result := WriteResult{Inserted: len(inserted)}
	var conflicted []string
	for _, bar := range bars {
		if !inserted[bar.Date] {
			conflicted = append(conflicted, bar.Date)
		}
	}
	if len(conflicted) == 0 {
		return result, nil
	}
	rows, err = s.pool.Query(ctx, plan.classifySQL(), append(args, conflicted)...)
	if err != nil {
		return WriteResult{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var date string
		var existed, differs, precedence bool
		if err := rows.Scan(&date, &existed, &differs, &precedence); err != nil {
			return WriteResult{}, err
		}
		result.classify(date, existed, differs, precedence)
	}
	return result, rows.Err()
}

// classify counts one bar that hit a conflict.
func (w *WriteResult) classify(date string, existed, differs, precedence bool) {
	switch {
	case !existed:
		w.Unseen++
	case differs:
		w.Differs++
		w.DifferingDates = append(w.DifferingDates, date)
		if precedence {
			w.PythonWouldChange++
		}
	default:
		w.Same++
	}
}

// Rows reads stored bars for symbols with from <= date <= to.
func (s *PGStore) Rows(ctx context.Context, market Market, symbols []string, from, to string) ([]StoredBar, error) {
	plan, ok := writePlans[market]
	if !ok {
		return nil, fmt.Errorf("dailycandle: unknown market")
	}
	start, err := time.Parse("2006-01-02", from)
	if err != nil {
		return nil, err
	}
	end, err := time.Parse("2006-01-02", to)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, plan.readSQL(), symbols, start.UTC(), end.UTC())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StoredBar
	for rows.Next() {
		stored := StoredBar{Bar: Bar{Market: market}}
		var closed bool
		if err := rows.Scan(&stored.Symbol, &stored.Partition, &stored.Date, &stored.Open, &stored.High,
			&stored.Low, &stored.Close, &stored.AdjClose, &stored.Volume, &stored.Value, &stored.Source,
			&stored.IngestedAt, &stored.FirstReceivedAt, &closed); err != nil {
			return nil, err
		}
		stored.Closed = &closed
		out = append(out, stored)
	}
	return out, rows.Err()
}

// writePlan is one table's columns. Every value is sent as text and cast in
// SQL, so the numeric text reaches the column exactly as the Python writer
// binds it.
type writePlan struct {
	table      string
	keys       []column
	values     []column
	precedence string
	// The compare read: readIdent selects (symbol, partition), readValues
	// (open, high, low, close, adj_close, volume, value) as text.
	readFrom   string
	readWhere  string
	readIdent  string
	readValues string
	readClosed string
}

type column struct {
	name string
	kind string
}

// Source precedence of the Python change statement (t = stored, i = incoming).
const (
	sourcePrecedence = "t.source = 'yahoo_fallback' OR i.source = 'kis' OR i.source = 'toss_fallback' OR i.source = t.source"
	cryptoPrecedence = "NOT (t.is_closed = TRUE AND i.is_closed = TRUE AND t.source = i.source)"
)

var writePlans = map[Market]writePlan{
	MarketKR: {
		table:      "kr_candles_1d",
		keys:       []column{{"time", "timestamptz"}, {"symbol", "text"}, {"venue", "text"}},
		values:     []column{{"open", "numeric"}, {"high", "numeric"}, {"low", "numeric"}, {"close", "numeric"}, {"volume", "numeric"}, {"value", "numeric"}, {"source", "text"}},
		precedence: sourcePrecedence,
		readFrom:   "public.kr_candles_1d AS t",
		readWhere:  "t.symbol = ANY($1::text[])",
		readIdent:  "t.symbol, t.venue",
		readValues: "t.open::text, t.high::text, t.low::text, t.close::text, NULL::text, t.volume::text, t.value::text",
		readClosed: "TRUE",
	},
	MarketUS: {
		table:      "us_candles_1d",
		keys:       []column{{"time", "timestamptz"}, {"symbol", "text"}, {"exchange", "text"}},
		values:     []column{{"open", "numeric"}, {"high", "numeric"}, {"low", "numeric"}, {"close", "numeric"}, {"adj_close", "numeric"}, {"volume", "numeric"}, {"value", "numeric"}, {"source", "text"}},
		precedence: sourcePrecedence,
		readFrom:   "public.us_candles_1d AS t",
		readWhere:  "t.symbol = ANY($1::text[])",
		readIdent:  "t.symbol, t.exchange",
		readValues: "t.open::text, t.high::text, t.low::text, t.close::text, t.adj_close::text, t.volume::text, t.value::text",
		readClosed: "TRUE",
	},
	MarketCrypto: {
		table:      "crypto_candles_1d",
		keys:       []column{{"instrument_id", "bigint"}, {"time", "timestamptz"}},
		values:     []column{{"open", "numeric"}, {"high", "numeric"}, {"low", "numeric"}, {"close", "numeric"}, {"base_volume", "numeric"}, {"quote_volume", "numeric"}, {"is_closed", "boolean"}, {"source", "text"}},
		precedence: cryptoPrecedence,
		readFrom:   "public.crypto_candles_1d AS t JOIN public.crypto_instruments AS ci ON ci.id = t.instrument_id AND ci.venue = 'upbit' AND ci.product = 'spot'",
		// Every row, open ones included: an open row is a coverage gap that
		// still occupies the key (compare reports it as blocked_by_open_row).
		readWhere:  "ci.venue_symbol = ANY($1::text[])",
		readClosed: "t.is_closed",
		readIdent:  "ci.venue_symbol, 'upbit_' || lower(ci.quote_asset)",
		readValues: "t.open::text, t.high::text, t.low::text, t.close::text, NULL::text, t.base_volume::text, COALESCE(t.quote_volume::text, '')",
	},
	// The same table, columns and conflict rule as Upbit; only the
	// instrument identity differs (venue binance, product usdm_futures).
	MarketBinanceUSDM: {
		table:      "crypto_candles_1d",
		keys:       []column{{"instrument_id", "bigint"}, {"time", "timestamptz"}},
		values:     []column{{"open", "numeric"}, {"high", "numeric"}, {"low", "numeric"}, {"close", "numeric"}, {"base_volume", "numeric"}, {"quote_volume", "numeric"}, {"is_closed", "boolean"}, {"source", "text"}},
		precedence: cryptoPrecedence,
		readFrom:   "public.crypto_candles_1d AS t JOIN public.crypto_instruments AS ci ON ci.id = t.instrument_id AND ci.venue = 'binance' AND ci.product = 'usdm_futures'",
		readWhere:  "ci.venue_symbol = ANY($1::text[])",
		readClosed: "t.is_closed",
		readIdent:  "ci.venue_symbol, 'binance'",
		readValues: "t.open::text, t.high::text, t.low::text, t.close::text, NULL::text, t.base_volume::text, COALESCE(t.quote_volume::text, '')",
	},
}

func (p writePlan) columns() []column { return append(append([]column{}, p.keys...), p.values...) }

// incomingSQL is the typed rows of the text arrays $1..$n.
func (p writePlan) incomingSQL() string {
	columns := p.columns()
	names := make([]string, len(columns))
	params := make([]string, len(columns))
	casts := make([]string, len(columns))
	for index, column := range columns {
		names[index] = column.name
		params[index] = fmt.Sprintf("$%d::text[]", index+1)
		casts[index] = fmt.Sprintf("CAST(i.%s AS %s) AS %s", column.name, column.kind, column.name)
	}
	return fmt.Sprintf("SELECT %s\n    FROM unnest(%s) AS i(%s)",
		strings.Join(casts, ", "), strings.Join(params, ", "), strings.Join(names, ", "))
}

func (p writePlan) names() string {
	columns := p.columns()
	names := make([]string, len(columns))
	for index, column := range columns {
		names[index] = column.name
	}
	return strings.Join(names, ", ")
}

func (p writePlan) keyNames() string {
	names := make([]string, len(p.keys))
	for index, key := range p.keys {
		names[index] = key.name
	}
	return strings.Join(names, ", ")
}

// insertSQL is the one write: new bars only, both receipt columns set to the
// statement time, the dates actually inserted returned. A plain INSERT (no
// data-modifying CTE) so the Timescale hypertable path is the ordinary one.
func (p writePlan) insertSQL() string {
	return fmt.Sprintf(`INSERT INTO public.%s (%s, ingested_at, first_received_at)
SELECT %s, statement_timestamp(), statement_timestamp()
FROM (
    %s
) AS i
ON CONFLICT (%s) DO NOTHING
RETURNING to_char(time AT TIME ZONE 'UTC', 'YYYY-MM-DD')`,
		p.table, p.names(), p.names(), p.incomingSQL(), p.keyNames())
}

// classifySQL compares the bars that hit a conflict ($n+1: their dates) with
// the stored rows, as the Python change statement would: values and source
// IS DISTINCT FROM, and its source precedence.
func (p writePlan) classifySQL() string {
	columns := p.columns()
	stored := make([]string, len(p.values))
	incoming := make([]string, len(p.values))
	for index, value := range p.values {
		stored[index] = "t." + value.name
		incoming[index] = "i." + value.name
	}
	match := make([]string, len(p.keys))
	for index, key := range p.keys {
		match[index] = fmt.Sprintf("t.%s = i.%s", key.name, key.name)
	}
	return fmt.Sprintf(`SELECT to_char(i.time AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS date,
       t.time IS NOT NULL AS existed,
       COALESCE((%s) IS DISTINCT FROM (%s), FALSE) AS differs,
       COALESCE((%s), FALSE) AS precedence
FROM (
    %s
) AS i
LEFT JOIN public.%s AS t ON %s
WHERE to_char(i.time AT TIME ZONE 'UTC', 'YYYY-MM-DD') = ANY($%d::text[])
ORDER BY 1`,
		strings.Join(stored, ", "), strings.Join(incoming, ", "), p.precedence,
		p.incomingSQL(), p.table, strings.Join(match, " AND "), len(columns)+1)
}

func (p writePlan) readSQL() string {
	return fmt.Sprintf(`SELECT %s, to_char(t.time AT TIME ZONE 'UTC', 'YYYY-MM-DD'), %s, t.source, t.ingested_at, t.first_received_at, %s
FROM %s
WHERE %s AND t.time >= $2 AND t.time <= $3
ORDER BY 1, 3`, p.readIdent, p.readValues, p.readClosed, p.readFrom, p.readWhere)
}

// args builds one text array per column.
func (p writePlan) args(bars []Bar, instruments map[string]int64) ([]any, error) {
	columns := p.columns()
	arrays := make([][]*string, len(columns))
	for _, bar := range bars {
		values := map[string]*string{
			"time":      ptr(bar.Time().Format(time.RFC3339)),
			"symbol":    ptr(bar.Symbol),
			"venue":     ptr(bar.Partition),
			"exchange":  ptr(bar.Partition),
			"open":      ptr(bar.Open),
			"high":      ptr(bar.High),
			"low":       ptr(bar.Low),
			"close":     ptr(bar.Close),
			"adj_close": bar.AdjClose,
			"volume":    ptr(bar.Volume),
			"value":     ptr(bar.Value),
			"source":    ptr(bar.Source),
			// crypto: base_volume = volume, quote_volume = value, is_closed TRUE.
			"base_volume":  ptr(bar.Volume),
			"quote_volume": ptr(bar.Value),
			"is_closed":    ptr("true"),
		}
		if p.table == "crypto_candles_1d" {
			id, ok := instruments[bar.Symbol]
			if !ok {
				return nil, ErrNotSeeded
			}
			values["instrument_id"] = ptr(fmt.Sprint(id))
		}
		for index, column := range columns {
			arrays[index] = append(arrays[index], values[column.name])
		}
	}
	args := make([]any, len(arrays))
	for index := range arrays {
		args[index] = arrays[index]
	}
	return args, nil
}

func ptr(value string) *string { return &value }
