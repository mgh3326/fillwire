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
}

type handler struct {
	contains string
	rows     func(args []any) ([][]any, error)
}

type call struct {
	sql  string
	args []any
}

func (f *fakeDB) on(contains string, rows func(args []any) ([][]any, error)) {
	f.handlers = append(f.handlers, handler{contains, rows})
}

func (f *fakeDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.calls = append(f.calls, call{sql, args})
	for _, h := range f.handlers {
		if strings.Contains(sql, h.contains) {
			data, err := h.rows(args)
			if err != nil {
				return nil, err
			}
			return &fakeRows{data: data}, nil
		}
	}
	f.t.Fatalf("unexpected statement: %s", sql)
	return nil, nil
}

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
	db.on("FROM public.crypto_candles_1m", func(args []any) ([][]any, error) {
		if args[0] != "KRW-BTC" {
			t.Errorf("symbol arg = %v", args[0])
		}
		return [][]any{
			{t0, "1", "2", "0.5", "1.5", "10", "15", "upbit_rest_1m", received, true},
			{t0.Add(time.Minute), "1", "1", "1", "1", "0", nil, "upbit_ws_1m", nil, false},
		}, nil
	})
	db.on("upbit_minute_collection_coverage", func([]any) ([][]any, error) {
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
	if sql := db.calls[0].sql; !strings.Contains(sql, "c.source_event_at") || !strings.Contains(sql, "i.venue = 'upbit' AND i.product = 'spot'") {
		t.Fatalf("1m read reads source_event_at as first receipt, one venue: %s", sql)
	}
}

func TestCoverageWithoutGrantReadsAsNone(t *testing.T) {
	db := &fakeDB{t: t}
	db.on("FROM public.crypto_candles_1m", func([]any) ([][]any, error) { return nil, nil })
	db.on("upbit_minute_collection_coverage", func([]any) ([][]any, error) {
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
	broken.on("FROM public.crypto_candles_1m", func([]any) ([][]any, error) { return nil, nil })
	broken.on("upbit_minute_collection_coverage", func([]any) ([][]any, error) { return nil, errors.New("connection reset") })
	if _, err := NewPG(broken, nil).Read(context.Background(), minuteSeries, r); err == nil {
		t.Fatal("any other coverage failure is a read failure")
	}
}

func TestReadDayUsesFirstReceivedAt(t *testing.T) {
	db := &fakeDB{t: t}
	db.on("FROM public.crypto_candles_1d", func([]any) ([][]any, error) { return nil, nil })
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
	db.on("SELECT id FROM public.crypto_instruments", func([]any) ([][]any, error) {
		selects++
		if selects == 1 {
			return nil, nil
		}
		return [][]any{{int64(42)}}, nil
	})
	db.on("INSERT INTO public.crypto_instruments", func(args []any) ([][]any, error) {
		if args[0] != "KRW-BTC" || args[1] != "BTC" {
			t.Errorf("seed args = %v", args)
		}
		return nil, nil
	})
	db.on("INSERT INTO public.crypto_candles_1m", func(args []any) ([][]any, error) {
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
	db.on("SELECT id FROM public.crypto_instruments", func([]any) ([][]any, error) { return nil, nil })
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
