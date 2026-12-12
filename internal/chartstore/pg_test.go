package chartstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

// fakeDB answers each statement through a handler keyed by a SQL fragment.
type fakeDB struct {
	t        *testing.T
	handlers []handler
	calls    []call
	// version is the committed state; a transaction reads the version it
	// began at (a REPEATABLE READ snapshot), a bare statement the latest.
	version int
	// afterQuery, when set, runs after each statement (another session's
	// commit landing between two statements).
	afterQuery func(sql string)
	txs        []pgx.TxOptions
}

type handler struct {
	contains string
	// rows answers a statement; version is the committed state it sees.
	rows func(args []any, version int) ([][]any, error)
}

type call struct {
	sql  string
	args []any
	inTx bool
}

func (f *fakeDB) on(contains string, rows func(args []any, _ int) ([][]any, error)) {
	f.handlers = append(f.handlers, handler{contains, rows})
}

func (f *fakeDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	return f.query(sql, args, f.version, false)
}

func (f *fakeDB) query(sql string, args []any, version int, inTx bool) (pgx.Rows, error) {
	f.calls = append(f.calls, call{sql: sql, args: args, inTx: inTx})
	if f.afterQuery != nil {
		defer f.afterQuery(sql)
	}
	for _, h := range f.handlers {
		if strings.Contains(sql, h.contains) {
			data, err := h.rows(args, version)
			if err != nil {
				return nil, err
			}
			return &fakeRows{data: data}, nil
		}
	}
	f.t.Fatalf("unexpected statement: %s", sql)
	return nil, nil
}

func (f *fakeDB) BeginTx(_ context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	f.txs = append(f.txs, opts)
	return &fakeTx{db: f, version: f.version}, nil
}

// fakeTx reads the snapshot taken at BeginTx. Unused pgx.Tx methods panic
// through the nil embedded interface.
type fakeTx struct {
	pgx.Tx
	db      *fakeDB
	version int
}

func (t *fakeTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	return t.db.query(sql, args, t.version, true)
}
func (t *fakeTx) Rollback(context.Context) error { return nil }

func (f *fakeDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	rows, err := f.Query(ctx, sql, args...)
	return fakeRow{rows: rows, err: err}
}

func (f *fakeDB) count(fragment string) int {
	n := 0
	for _, c := range f.calls {
		if strings.Contains(c.sql, fragment) {
			n++
		}
	}
	return n
}

type fakeRow struct {
	rows pgx.Rows
	err  error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		return pgx.ErrNoRows
	}
	return r.rows.Scan(dest...)
}

type fakeRows struct {
	data [][]any
	i    int
}

func (r *fakeRows) Close()                                       {}
func (r *fakeRows) Err() error                                   { return nil }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) Values() ([]any, error)                       { return r.data[r.i-1], nil }
func (r *fakeRows) RawValues() [][]byte                          { return nil }
func (r *fakeRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeRows) Next() bool {
	if r.i >= len(r.data) {
		return false
	}
	r.i++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	row := r.data[r.i-1]
	if len(row) != len(dest) {
		return fmt.Errorf("scan: %d values into %d targets", len(row), len(dest))
	}
	for i, d := range dest {
		v := row[i]
		switch p := d.(type) {
		case *time.Time:
			*p = v.(time.Time)
		case *string:
			*p = v.(string)
		case *bool:
			*p = v.(bool)
		case *int64:
			*p = v.(int64)
		case **string:
			if v == nil {
				*p = nil
			} else {
				s := v.(string)
				*p = &s
			}
		case **time.Time:
			if v == nil {
				*p = nil
			} else {
				t := v.(time.Time)
				*p = &t
			}
		default:
			return fmt.Errorf("scan: unsupported target %T", d)
		}
	}
	return nil
}

var (
	minuteSeries = chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1m}
	daySeries    = chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "USDT-BTC", Interval: chartapi.Interval1d}
	t0           = time.Date(2026, 11, 30, 2, 0, 0, 0, time.UTC)
)

func TestReadMinuteBarsAndCoverage(t *testing.T) {
	db := &fakeDB{t: t}
	received := t0.Add(63 * time.Second)
	db.on("FROM public.crypto_candles_1m", func(args []any, _ int) ([][]any, error) {
		if args[0] != "KRW-BTC" || args[3] != "upbit" {
			t.Errorf("symbol, venue args = %v, %v", args[0], args[3])
		}
		return [][]any{
			{t0, "1", "2", "0.5", "1.5", "10", "15", "upbit_rest_1m", received, true},
			{t0.Add(time.Minute), "1", "1", "1", "1", "0", nil, "upbit_ws_1m", nil, false},
		}, nil
	})
	db.on("upbit_minute_collection_coverage", func([]any, int) ([][]any, error) {
		return [][]any{{t0.Add(2 * time.Minute), t0.Add(5 * time.Minute)}}, nil
	})
	pg := NewPG(db, nil)
	got, err := pg.Read(context.Background(), minuteSeries, chartapi.Range{From: t0, Until: t0.Add(10 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bars) != 2 || got.Bars[0].Value != "15" || !got.Bars[0].FirstReceivedAt.Equal(received) || !got.Bars[0].Closed {
		t.Fatalf("bars = %+v", got.Bars)
	}
	if b := got.Bars[1]; b.Value != "" || !b.FirstReceivedAt.IsZero() || b.Closed {
		t.Fatalf("NULL value/receipt and an open row: %+v", b)
	}
	if len(got.NoTrade) != 1 || !got.NoTrade[0].From.Equal(t0.Add(2*time.Minute)) {
		t.Fatalf("no-trade = %+v", got.NoTrade)
	}
	if sql := db.calls[0].sql; !strings.Contains(sql, "c.source_event_at") || !strings.Contains(sql, "i.venue = $4 AND i.product = 'spot'") {
		t.Fatalf("1m read reads source_event_at as first receipt, one venue: %s", sql)
	}
}

// The Python collector commits a walk's candles and its coverage receipt in
// one transaction. A commit landing between the candle and coverage statements
// must not show the receipt without its candles: the minute would read as a
// no_trade minute instead of a missing (fetched) one.
func TestCandlesAndCoverageComeFromOneSnapshot(t *testing.T) {
	traded := t0.Add(3 * time.Minute)
	db := &fakeDB{t: t}
	db.on("FROM public.crypto_candles_1m", func(_ []any, version int) ([][]any, error) {
		if version == 0 {
			return nil, nil
		}
		return [][]any{{traded, "1", "1", "1", "1", "1", "1", "upbit_rest_1m", traded.Add(time.Minute), true}}, nil
	})
	db.on("upbit_minute_collection_coverage", func(_ []any, version int) ([][]any, error) {
		if version == 0 {
			return nil, nil
		}
		return [][]any{{t0, t0.Add(10 * time.Minute)}}, nil
	})
	db.afterQuery = func(sql string) {
		if strings.Contains(sql, "FROM public.crypto_candles_1m") {
			db.version = 1 // the Python walk commits now
		}
	}
	got, err := NewPG(db, nil).Read(context.Background(), minuteSeries, chartapi.Range{From: t0, Until: t0.Add(10 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	stored := map[int64]bool{}
	for _, b := range got.Bars {
		stored[b.Time.UnixNano()] = true
	}
	for _, r := range got.NoTrade {
		if r.Contains(traded) && !stored[traded.UnixNano()] {
			t.Fatalf("coverage %v certifies %s as no-trade but its candle is not in the same read", r, traded)
		}
	}
	if len(db.txs) != 1 || db.txs[0].IsoLevel != pgx.RepeatableRead || db.txs[0].AccessMode != pgx.ReadOnly {
		t.Fatalf("transactions = %+v, want one read-only REPEATABLE READ", db.txs)
	}
	for _, c := range db.calls {
		if !c.inTx {
			t.Fatalf("%s ran outside the snapshot", c.sql)
		}
	}
}

func TestCoverageWithoutGrantReadsAsNone(t *testing.T) {
	db := &fakeDB{t: t}
	db.on("FROM public.crypto_candles_1m", func([]any, int) ([][]any, error) { return nil, nil })
	db.on("upbit_minute_collection_coverage", func([]any, int) ([][]any, error) {
		return nil, &pgconn.PgError{Code: "42501", Message: "permission denied"}
	})
	pg := NewPG(db, nil)
	r := chartapi.Range{From: t0, Until: t0.Add(time.Hour)}
	for range 2 {
		if _, err := pg.Read(context.Background(), minuteSeries, r); err != nil {
			t.Fatal(err)
		}
	}
	if n := db.count("upbit_minute_collection_coverage"); n != 1 {
		t.Fatalf("coverage queried %d times; a refused grant is not retried", n)
	}

	broken := &fakeDB{t: t}
	broken.on("FROM public.crypto_candles_1m", func([]any, int) ([][]any, error) { return nil, nil })
	broken.on("upbit_minute_collection_coverage", func([]any, int) ([][]any, error) { return nil, errors.New("connection reset") })
	if _, err := NewPG(broken, nil).Read(context.Background(), minuteSeries, r); err == nil {
		t.Fatal("any other coverage failure is a read failure")
	}
}

func TestReadDayUsesFirstReceivedAt(t *testing.T) {
	db := &fakeDB{t: t}
	db.on("FROM public.crypto_candles_1d", func([]any, int) ([][]any, error) { return nil, nil })
	if _, err := NewPG(db, nil).Read(context.Background(), daySeries, chartapi.Range{From: t0, Until: t0.Add(48 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if len(db.calls) != 1 || !strings.Contains(db.calls[0].sql, "c.first_received_at") {
		t.Fatalf("calls = %+v; a day read has no coverage query and reads first_received_at", db.calls)
	}
}

func closedBar(at time.Time, v string) chartapi.Bar {
	return chartapi.Bar{Time: at, Open: v, High: v, Low: v, Close: v, Volume: "2", Value: "", Source: "upbit_rest_recovery_1m", FirstReceivedAt: at.Add(63 * time.Second), Closed: true}
}

func TestWriteSeedsAKRWInstrumentAndCountsInserts(t *testing.T) {
	db := &fakeDB{t: t}
	selects := 0
	db.on("SELECT id FROM public.crypto_instruments", func([]any, int) ([][]any, error) {
		selects++
		if selects == 1 {
			return nil, nil
		}
		return [][]any{{int64(42)}}, nil
	})
	db.on("INSERT INTO public.crypto_instruments", func(args []any, _ int) ([][]any, error) {
		if args[0] != "KRW-BTC" || args[1] != "BTC" {
			t.Errorf("seed args = %v", args)
		}
		return nil, nil
	})
	db.on("INSERT INTO public.crypto_candles_1m", func(args []any, _ int) ([][]any, error) {
		return [][]any{{t0}}, nil // one of two inserted; the other existed
	})
	w := DBWriter{PG: NewPG(db, nil)}
	n, err := w.Write(context.Background(), minuteSeries, []chartapi.Bar{closedBar(t0, "1"), closedBar(t0.Add(time.Minute), "2")})
	if err != nil || n != 1 {
		t.Fatalf("inserted %d, %v", n, err)
	}
	ins := db.calls[len(db.calls)-1]
	if ins.args[0] != int64(42) || len(ins.args) != 1+2*9 {
		t.Fatalf("insert args = %v", ins.args)
	}
	if ins.args[7] != nil {
		t.Fatalf("an unknown value binds NULL, got %v", ins.args[7])
	}
	// The instrument id is cached.
	if _, err := w.Write(context.Background(), minuteSeries, []chartapi.Bar{closedBar(t0, "1")}); err != nil {
		t.Fatal(err)
	}
	if selects != 2 {
		t.Fatalf("instrument selects = %d, want 2 (cached after the seed)", selects)
	}
}

func TestWriteFailsClosedForAMissingNonKRWInstrument(t *testing.T) {
	db := &fakeDB{t: t}
	db.on("SELECT id FROM public.crypto_instruments", func([]any, int) ([][]any, error) { return nil, nil })
	b := closedBar(time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC), "1")
	b.Source = "upbit"
	_, err := DBWriter{PG: NewPG(db, nil)}.Write(context.Background(), daySeries, []chartapi.Bar{b})
	if err == nil || !strings.Contains(err.Error(), "seed the instrument") {
		t.Fatalf("err = %v", err)
	}
	if db.count("INSERT") != 0 {
		t.Fatal("a USDT- instrument is never seeded")
	}
}

func TestWriteRefusesBarsOutsideTheContract(t *testing.T) {
	db := &fakeDB{t: t}
	w := DBWriter{PG: NewPG(db, nil)}
	open := closedBar(t0, "1")
	open.Closed = false
	unsourced := closedBar(t0, "1")
	unsourced.Source = ""
	unreceived := closedBar(t0, "1")
	unreceived.FirstReceivedAt = time.Time{}
	nan := closedBar(t0, "NaN")
	for name, b := range map[string]chartapi.Bar{"open": open, "unsourced": unsourced, "unreceived": unreceived, "nan": nan} {
		if _, err := w.Write(context.Background(), minuteSeries, []chartapi.Bar{b}); err == nil {
			t.Errorf("%s bar was accepted", name)
		}
	}
	if len(db.calls) != 0 {
		t.Fatal("a refused batch reached the database")
	}
}

func TestInsertStatementsMirrorThePythonWriters(t *testing.T) {
	bars := []chartapi.Bar{closedBar(t0, "1"), closedBar(t0.Add(time.Minute), "2")}
	sql, args := insertMinuteSQL(7, bars)
	want := "INSERT INTO public.crypto_candles_1m (instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source, source_event_at) VALUES " +
		"($1, $2, $3::numeric, $4::numeric, $5::numeric, $6::numeric, $7::numeric, $8::numeric, TRUE, $9, $10), " +
		"($1, $11, $12::numeric, $13::numeric, $14::numeric, $15::numeric, $16::numeric, $17::numeric, TRUE, $18, $19)" +
		" ON CONFLICT (instrument_id, time) DO NOTHING RETURNING time"
	if sql != want {
		t.Fatalf("1m insert:\n%s\nwant\n%s", sql, want)
	}
	if len(args) != 19 || args[9] != bars[0].FirstReceivedAt {
		t.Fatalf("1m args = %v", args)
	}
	sql, args = insertDaySQL(7, bars[:1])
	want = "INSERT INTO public.crypto_candles_1d (instrument_id, time, open, high, low, close, base_volume, quote_volume, is_closed, source, ingested_at, first_received_at) VALUES " +
		"($1, $2, $3::numeric, $4::numeric, $5::numeric, $6::numeric, $7::numeric, $8::numeric, TRUE, $9, statement_timestamp(), statement_timestamp())" +
		" ON CONFLICT (instrument_id, time) DO NOTHING RETURNING time"
	if sql != want || len(args) != 9 {
		t.Fatalf("1d insert:\n%s\nwant\n%s (%d args)", sql, want, len(args))
	}
	for _, s := range []string{sql} {
		for _, banned := range []string{"UPDATE", "DELETE", "DO UPDATE"} {
			if strings.Contains(s, banned) {
				t.Fatalf("the writer role holds INSERT only: %s", s)
			}
		}
	}
}

var (
	binanceMinute = chartapi.Series{Market: "crypto", Venue: "binance", Symbol: "BTCUSDT", Interval: chartapi.Interval1m}
	binanceDay    = chartapi.Series{Market: "crypto", Venue: "binance", Symbol: "ETHUSDT", Interval: chartapi.Interval1d}
)

// A Binance spot series reads the same crypto candle tables through the
// binance instrument, with the same first-receipt columns as Upbit, and no
// Upbit coverage query.
func TestReadBinanceUsesTheBinanceInstrument(t *testing.T) {
	for _, tc := range []struct {
		series  chartapi.Series
		table   string
		receipt string
	}{
		{binanceMinute, "public.crypto_candles_1m", "c.source_event_at"},
		{binanceDay, "public.crypto_candles_1d", "c.first_received_at"},
	} {
		db := &fakeDB{t: t}
		var args []any
		db.on("FROM "+tc.table, func(a []any, _ int) ([][]any, error) {
			args = a
			return [][]any{{t0, "1", "2", "0.5", "1.5", "10", "15", "binance_rest_1m", t0.Add(time.Minute), true}}, nil
		})
		got, err := NewPG(db, nil).Read(context.Background(), tc.series, chartapi.Range{From: t0, Until: t0.Add(time.Hour)})
		if err != nil || len(got.Bars) != 1 || got.NoTrade != nil {
			t.Fatalf("%s: %+v, %v", tc.series.Key(), got, err)
		}
		if len(db.calls) != 1 || len(db.txs) != 0 || !strings.Contains(db.calls[0].sql, tc.receipt) {
			t.Fatalf("%s: calls = %+v; one plain read of %s, no coverage query", tc.series.Key(), db.calls, tc.receipt)
		}
		if args[0] != tc.series.Symbol || args[3] != "binance" {
			t.Fatalf("%s: args = %v, want the symbol and venue binance", tc.series.Key(), args)
		}
	}
}

func TestWriteBinanceInsertsThroughTheBinanceInstrument(t *testing.T) {
	db := &fakeDB{t: t}
	db.on("SELECT id FROM public.crypto_instruments", func(args []any, _ int) ([][]any, error) {
		if args[0] != "binance" || args[1] != "BTCUSDT" {
			t.Errorf("instrument args = %v", args)
		}
		return [][]any{{int64(9)}}, nil
	})
	db.on("INSERT INTO public.crypto_candles_1m", func([]any, int) ([][]any, error) { return [][]any{{t0}}, nil })
	b := closedBar(t0, "1")
	b.Source = "binance_rest_1m"
	n, err := DBWriter{PG: NewPG(db, nil)}.Write(context.Background(), binanceMinute, []chartapi.Bar{b})
	if err != nil || n != 1 {
		t.Fatalf("inserted %d, %v", n, err)
	}
	if ins := db.calls[len(db.calls)-1]; ins.args[0] != int64(9) || ins.args[8] != "binance_rest_1m" {
		t.Fatalf("insert args = %v", ins.args)
	}
}

// Binance spot is lookup-only: a missing instrument is reported and nothing
// is seeded or written.
func TestWriteBinanceNeverSeedsAMissingInstrument(t *testing.T) {
	for _, s := range []chartapi.Series{binanceMinute, binanceDay} {
		db := &fakeDB{t: t}
		db.on("SELECT id FROM public.crypto_instruments", func([]any, int) ([][]any, error) { return nil, nil })
		b := closedBar(t0, "1")
		b.Source = "binance_rest_1m"
		n, err := DBWriter{PG: NewPG(db, nil)}.Write(context.Background(), s, []chartapi.Bar{b})
		if !errors.Is(err, ErrInstrumentUnresolved) || n != 0 {
			t.Fatalf("%s: inserted %d, %v; want ErrInstrumentUnresolved", s.Key(), n, err)
		}
		if db.count("INSERT") != 0 {
			t.Fatalf("%s: a Binance instrument is never seeded or written", s.Key())
		}
	}
}

// The instrument cache is per venue: the same symbol text on another venue is
// another instrument.
func TestInstrumentCacheIsPerVenue(t *testing.T) {
	db := &fakeDB{t: t}
	db.on("SELECT id FROM public.crypto_instruments", func(args []any, _ int) ([][]any, error) {
		if args[0] == "binance" {
			return [][]any{{int64(2)}}, nil
		}
		return [][]any{{int64(1)}}, nil
	})
	pg := NewPG(db, nil)
	up, err1 := pg.instrumentID(context.Background(), "upbit", "USDT-BTC")
	bn, err2 := pg.instrumentID(context.Background(), "binance", "USDT-BTC")
	if err1 != nil || err2 != nil || up != 1 || bn != 2 {
		t.Fatalf("ids %d %d, %v %v", up, bn, err1, err2)
	}
}

// A KRW market no collector has stored yet gets its instrument row seeded with
// its own base asset, the same as the Python writers do.
func TestWriteSeedsAnyNewKRWMarketWithItsBaseAsset(t *testing.T) {
	db := &fakeDB{t: t}
	selects := 0
	db.on("SELECT id FROM public.crypto_instruments", func(args []any, _ int) ([][]any, error) {
		if args[0] != "upbit" || args[1] != "KRW-NEWCOIN" {
			t.Errorf("select args = %v", args)
		}
		selects++
		if selects == 1 {
			return nil, nil
		}
		return [][]any{{int64(77)}}, nil
	})
	var seeded []any
	db.on("INSERT INTO public.crypto_instruments", func(args []any, _ int) ([][]any, error) {
		seeded = args
		return nil, nil
	})
	db.on("INSERT INTO public.crypto_candles_1d", func([]any, int) ([][]any, error) { return [][]any{{t0}}, nil })
	s := chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "KRW-NEWCOIN", Interval: chartapi.Interval1d}
	b := closedBar(t0, "1")
	b.Source = "upbit"
	if n, err := (DBWriter{PG: NewPG(db, nil)}).Write(context.Background(), s, []chartapi.Bar{b}); err != nil || n != 1 {
		t.Fatalf("inserted %d, %v", n, err)
	}
	if len(seeded) != 2 || seeded[0] != "KRW-NEWCOIN" || seeded[1] != "NEWCOIN" {
		t.Fatalf("seed args = %v", seeded)
	}
}
