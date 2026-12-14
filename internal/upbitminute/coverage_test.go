package upbitminute

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type delivery struct {
	market  string
	bars    []Bar
	covered []minuteWindow
}

func recordDeliveries(out *[]delivery) marketSink {
	return func(_ context.Context, market string, bars []Bar, covered []minuteWindow) (int, error) {
		*out = append(*out, delivery{market, slices.Clone(bars), slices.Clone(covered)})
		return len(bars), nil
	}
}

func at(minute int) time.Time { return fixtureMinute.Add(time.Duration(minute) * time.Minute) }

func flushOne(t *testing.T, p *marketProgress, market string) delivery {
	t.Helper()
	var got []delivery
	if err := p.flush(t.Context(), market, recordDeliveries(&got)); err != nil || len(got) > 1 {
		t.Fatalf("flush delivered %d times, error %v", len(got), err)
	}
	if len(got) == 0 {
		return delivery{}
	}
	return got[0]
}

func TestCoverageIncludesQuietMinutes(t *testing.T) {
	s := tradeStream{since: at(0), confirmedAt: at(3).Add(closeMargin), buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}}}
	s.add(tradeForRESTMinute(t, at(1)))
	state := marketProgress{next: at(0)}
	state.collect(&s, "KRW-BTC", at(3), at(3).Add(closeMargin))
	got := flushOne(t, &state, "KRW-BTC")
	if len(got.bars) != 1 || got.bars[0].Time != at(1) || !slices.Equal(got.covered, []minuteWindow{{at(0), at(3)}}) {
		t.Fatalf("expected one bar inside a three minute span, got %+v", got)
	}
	if again := flushOne(t, &state, "KRW-BTC"); again.covered != nil {
		t.Fatalf("delivered span was sent again: %+v", again)
	}
}

func TestCoverageStopsAtReconnectGapAndPendingRecovery(t *testing.T) {
	s := tradeStream{since: at(0), confirmedAt: at(2).Add(closeMargin), buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}}}
	state := marketProgress{next: at(0)}
	state.collect(&s, "KRW-BTC", at(2), at(2).Add(closeMargin))
	first := flushOne(t, &state, "KRW-BTC")
	if !slices.Equal(first.covered, []minuteWindow{{at(0), at(2)}}) {
		t.Fatalf("first run covered %+v", first.covered)
	}

	// The reconnected socket joins inside minute 3, so minutes 2 and 3 are unproven.
	s.since, s.confirmedAt = at(3).Add(30*time.Second), at(6).Add(closeMargin)
	state.collect(&s, "KRW-BTC", at(6), at(6).Add(closeMargin))
	second := flushOne(t, &state, "KRW-BTC")
	if !slices.Equal(second.covered, []minuteWindow{{at(4), at(6)}}) ||
		!slices.Equal(state.gaps, []minuteWindow{{at(2), at(4)}}) {
		t.Fatalf("coverage %+v crossed the gap %+v", second.covered, state.gaps)
	}

	// A response for part of the gap covers only that part.
	state.recovered(minuteWindow{at(2), at(3)}, nil)
	if third := flushOne(t, &state, "KRW-BTC"); !slices.Equal(third.covered, []minuteWindow{{at(2), at(3)}}) {
		t.Fatalf("partial recovery covered %+v", third.covered)
	}
	if fourth := flushOne(t, &state, "KRW-BTC"); fourth.covered != nil {
		t.Fatalf("minute pending recovery was covered: %+v", fourth.covered)
	}
}

func TestCoverageFollowsLateSocketProof(t *testing.T) {
	s := tradeStream{since: at(0), buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}}}
	state := marketProgress{next: at(0)}
	state.collect(&s, "KRW-BTC", at(1), at(1).Add(closeMargin+2*time.Second))
	if got := flushOne(t, &state, "KRW-BTC"); got.covered != nil {
		t.Fatalf("unproven minute covered: %+v", got.covered)
	}
	s.confirmedAt = at(1).Add(closeMargin)
	state.collect(&s, "KRW-BTC", at(1), at(1).Add(closeMargin+3*time.Second))
	if got := flushOne(t, &state, "KRW-BTC"); !slices.Equal(got.covered, []minuteWindow{{at(0), at(1)}}) {
		t.Fatalf("late proof covered %+v", got.covered)
	}
}

func TestFailedDeliveryKeepsSpanWithItsCandles(t *testing.T) {
	state := marketProgress{gaps: []minuteWindow{{at(0), at(2)}}}
	state.recovered(state.gaps[0], map[time.Time]Bar{at(1): {Market: "KRW-BTC", Time: at(1)}})
	failure := errors.New("database unavailable")
	err := state.flush(t.Context(), "KRW-BTC", func(context.Context, string, []Bar, []minuteWindow) (int, error) {
		return 0, failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("flush error %v", err)
	}
	got := flushOne(t, &state, "KRW-BTC")
	if len(got.bars) != 1 || !slices.Equal(got.covered, []minuteWindow{{at(0), at(2)}}) {
		t.Fatalf("retry lost the bar or its span: %+v", got)
	}
}

func TestOnlyFixedMarketsGetCoverage(t *testing.T) {
	for market, want := range map[string]bool{"KRW-BTC": true, "KRW-ETH": true, "KRW-XRP": true, "KRW-DOGE": false} {
		quiet := marketProgress{gaps: []minuteWindow{{at(0), at(1)}}}
		quiet.recovered(quiet.gaps[0], nil)
		if got := flushOne(t, &quiet, market); (got.covered != nil) != want {
			t.Errorf("%s coverage %+v, want coverage %v", market, got.covered, want)
		}
		traded := marketProgress{gaps: []minuteWindow{{at(0), at(1)}}}
		traded.recovered(traded.gaps[0], map[time.Time]Bar{at(0): {Market: market, Time: at(0)}})
		if got := flushOne(t, &traded, market); len(got.bars) != 1 || (got.covered != nil) != want {
			t.Errorf("%s delivery %+v, want coverage %v", market, got, want)
		}
	}
}

// Drive the real loop with no websocket, so every minute must come from REST.
func TestRunRecordsNoCoverageForFailedREST(t *testing.T) {
	var mu sync.Mutex
	failed := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/market/all":
			io.WriteString(w, `[{"market":"KRW-BTC"},{"market":"KRW-ETH"},{"market":"KRW-XRP"},{"market":"KRW-DOGE"}]`)
		case "/v1/candles/minutes/1":
			if r.URL.Query().Get("market") == "KRW-ETH" {
				mu.Lock()
				failed++
				mu.Unlock()
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Date", time.Now().Add(time.Minute).UTC().Format(http.TimeFormat))
			io.WriteString(w, "[]")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	covered := make(map[string]bool)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := collector{
		public: &publicClient{base: server.URL, http: server.Client()},
		held:   func(context.Context) ([]string, error) { return []string{"KRW-DOGE"}, nil },
		write: func(_ context.Context, market string, bars []Bar, spans []minuteWindow) (int, error) {
			mu.Lock()
			defer mu.Unlock()
			if len(spans) > 0 {
				covered[market] = true
			}
			// Stop once the healthy fixed markets are covered and ETH has failed.
			if covered["KRW-BTC"] && covered["KRW-XRP"] && failed > 0 {
				cancel()
			}
			return len(bars), nil
		},
		logger:   slog.New(slog.DiscardHandler),
		endpoint: "ws" + strings.TrimPrefix(server.URL, "http") + "/no-socket",
		lookback: 3 * time.Minute, refresh: time.Hour,
	}
	if err := c.run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("run ended with %v; covered %v, failed %d", err, covered, failed)
	}
	mu.Lock()
	defer mu.Unlock()
	if covered["KRW-ETH"] || covered["KRW-DOGE"] || !covered["KRW-BTC"] || !covered["KRW-XRP"] {
		t.Fatalf("unexpected coverage %v after %d failed requests", covered, failed)
	}
}

// fakePostgres keeps the one PostgreSQL behaviour the coverage write depends on:
// a failed statement aborts the transaction until a rollback to the savepoint.
// Each statement costs latency, as a network round trip does.
type fakePostgres struct {
	latency           time.Duration
	denied            bool
	code              string
	inTx, aborted     bool
	savepoint         int
	staged, committed []string
}

func (f *fakePostgres) Connect(context.Context) (driver.Conn, error) { return f, nil }
func (f *fakePostgres) Driver() driver.Driver                        { return nil }
func (f *fakePostgres) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("unused") }
func (f *fakePostgres) Close() error                                 { return nil }
func (f *fakePostgres) Begin() (driver.Tx, error) {
	f.inTx, f.aborted, f.staged = true, false, nil
	return f, nil
}

func (f *fakePostgres) Commit() error {
	defer func() { f.inTx, f.aborted = false, false }()
	if f.aborted {
		return errors.New("commit unexpectedly resulted in rollback")
	}
	f.committed = append(f.committed, f.staged...)
	return nil
}

func (f *fakePostgres) Rollback() error {
	f.inTx, f.aborted, f.staged = false, false, nil
	return nil
}

func (f *fakePostgres) roundTrip(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(f.latency):
		return nil
	}
}

func (f *fakePostgres) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if err := f.roundTrip(ctx); err != nil {
		return nil, err
	}
	coverage := strings.Contains(query, "INSERT INTO public.upbit_minute_collection_coverage")
	switch {
	case query == "ROLLBACK TO SAVEPOINT coverage":
		f.staged, f.aborted = f.staged[:f.savepoint], false
	case f.aborted:
		return nil, &pgconn.PgError{Code: "25P02"}
	case query == "SAVEPOINT coverage":
		f.savepoint = len(f.staged)
	case coverage && f.denied:
		f.aborted = true
		return nil, &pgconn.PgError{Code: f.code}
	case coverage:
		// One row for each server timestamp in the statement.
		for range strings.Count(query, "clock_timestamp()") {
			f.staged = append(f.staged, "coverage")
		}
	case strings.Contains(query, "INSERT INTO public.crypto_candles_1m"):
		// One row for each is_closed literal in the statement.
		for range strings.Count(query, "TRUE") {
			f.staged = append(f.staged, "candle")
		}
	default:
		return nil, errors.New("unexpected statement")
	}
	return driver.ResultNoRows, nil
}

func (f *fakePostgres) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := f.roundTrip(ctx); err != nil {
		return nil, err
	}
	return &oneID{}, nil
}

type oneID struct{ done bool }

func (*oneID) Columns() []string { return []string{"id"} }
func (*oneID) Close() error      { return nil }
func (r *oneID) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done, dest[0] = true, int64(1)
	return nil
}

func TestCoveragePermissionErrorKeepsCandles(t *testing.T) {
	bars := []Bar{{Market: "KRW-BTC", Time: at(0)}, {Market: "KRW-BTC", Time: at(1)}}
	spans := []minuteWindow{{at(0), at(2)}, {at(3), at(4)}}
	for _, tt := range []struct {
		name      string
		denied    bool
		code      string
		written   int
		committed []string
	}{
		{"granted", false, "", 2, []string{"candle", "candle", "coverage", "coverage"}},
		{"missing grant", true, "42501", 2, []string{"candle", "candle"}},
		// Anything else keeps the candles and spans together for a retry.
		{"other failure", true, "40001", 0, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakePostgres{denied: tt.denied, code: tt.code}
			db := sql.OpenDB(fake)
			defer db.Close()
			db.SetMaxOpenConns(1)
			var log strings.Builder
			write := postgresSink(db, slog.New(slog.NewTextHandler(&log, nil)))
			written, err := write(t.Context(), "KRW-BTC", bars, spans)
			if written != tt.written || (err == nil) != (tt.written == len(bars)) || !slices.Equal(fake.committed, tt.committed) {
				t.Fatalf("written %d, error %v, committed %v", written, err, fake.committed)
			}
			warnings := 0
			if tt.code == "42501" {
				warnings = 1
			}
			if strings.Count(log.String(), "coverage not recorded") != warnings {
				t.Fatalf("expected %d warnings: %s", warnings, &log)
			}
		})
	}
}

// A recovery page can hold a traded candle for each of its minutes. The write
// must not cost a round trip per candle, or a slow link never meets its deadline.
func TestFullRecoveryPageCommitsOnSlowLink(t *testing.T) {
	bars := make([]Bar, pageSize)
	for i := range bars {
		bars[i] = Bar{Market: "KRW-BTC", Time: at(i)}
	}
	fake := &fakePostgres{latency: 60 * time.Millisecond}
	db := sql.OpenDB(fake)
	defer db.Close()
	db.SetMaxOpenConns(1)
	write := postgresSink(db, slog.New(slog.DiscardHandler))
	written, err := write(t.Context(), "KRW-BTC", bars, []minuteWindow{{at(0), at(pageSize)}})
	candles := 0
	for _, row := range fake.committed {
		if row == "candle" {
			candles++
		}
	}
	if err != nil || written != pageSize || candles != pageSize || len(fake.committed) != pageSize+1 {
		t.Fatalf("written %d, error %v, committed %d candles of %d rows", written, err, candles, len(fake.committed))
	}
}
