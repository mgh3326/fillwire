package upbitminute

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type candleKey struct {
	id int64
	at time.Time
}

type storedCandle struct {
	open, high, low, close, base, quote, source string
	received                                    time.Time
}

type storedSpan struct {
	market      string
	from, until time.Time
}

// backfillDB models the three tables the backfill touches, including ON
// CONFLICT DO NOTHING and rollback.
type backfillDB struct {
	ids       map[string]int64
	candles   map[candleKey]storedCandle
	spans     map[storedSpan]bool
	refused   bool // the coverage insert fails with 42501
	txs       []driver.TxOptions
	savedRows map[candleKey]storedCandle
	savedSpan map[storedSpan]bool
	readOnly  bool
}

func newBackfillDB() *backfillDB {
	return &backfillDB{ids: map[string]int64{"KRW-BTC": 1, "KRW-XRP": 2, "KRW-DOGE": 3},
		candles: map[candleKey]storedCandle{}, spans: map[storedSpan]bool{}}
}

func (f *backfillDB) Connect(context.Context) (driver.Conn, error) { return f, nil }
func (f *backfillDB) Driver() driver.Driver                        { return nil }
func (f *backfillDB) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("unused") }
func (f *backfillDB) Close() error                                 { return nil }
func (f *backfillDB) Begin() (driver.Tx, error)                    { return nil, errors.New("unused") }

func (f *backfillDB) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	f.txs = append(f.txs, opts)
	f.readOnly, f.savedRows, f.savedSpan = opts.ReadOnly, maps.Clone(f.candles), maps.Clone(f.spans)
	return f, nil
}

func (f *backfillDB) Commit() error { f.readOnly = false; return nil }
func (f *backfillDB) Rollback() error {
	f.readOnly, f.candles, f.spans = false, f.savedRows, f.savedSpan
	return nil
}

func (f *backfillDB) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if f.readOnly {
		return nil, &pgconn.PgError{Code: "25006"}
	}
	if !strings.Contains(query, "ON CONFLICT") || !strings.Contains(query, "DO NOTHING") ||
		strings.Contains(query, "DO UPDATE") || strings.Contains(query, "DELETE") {
		return nil, errors.New("only insert-only statements are allowed")
	}
	n := 0
	switch {
	case strings.Contains(query, "INSERT INTO public.crypto_candles_1m"):
		for row := range slices.Chunk(args, 10) {
			key := candleKey{row[0].Value.(int64), row[1].Value.(time.Time).UTC()}
			if _, exists := f.candles[key]; exists {
				continue
			}
			text := func(i int) string { return row[i].Value.(string) }
			f.candles[key] = storedCandle{text(2), text(3), text(4), text(5), text(6), text(7), text(8), row[9].Value.(time.Time)}
			n++
		}
	case strings.Contains(query, "INSERT INTO public.upbit_minute_collection_coverage"):
		if f.refused {
			return nil, &pgconn.PgError{Code: "42501"}
		}
		for row := range slices.Chunk(args, 3) {
			span := storedSpan{row[0].Value.(string), row[1].Value.(time.Time).UTC(), row[2].Value.(time.Time).UTC()}
			if !slices.Contains(fixedMarkets, span.market) {
				return nil, &pgconn.PgError{Code: "23514"}
			}
			if !f.spans[span] {
				f.spans[span] = true
				n++
			}
		}
	default:
		return nil, errors.New("unexpected statement")
	}
	return driver.RowsAffected(n), nil
}

func (f *backfillDB) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	out := &valueRows{}
	switch query {
	case instrumentSQL:
		if id, ok := f.ids[args[0].Value.(string)]; ok {
			out.rows = [][]driver.Value{{id}}
		}
		out.columns = []string{"id"}
	case storedMinutesSQL:
		out.columns = []string{"time"}
		id, from, until := args[0].Value.(int64), args[1].Value.(time.Time), args[2].Value.(time.Time)
		for key := range f.candles {
			if key.id == id && !key.at.Before(from) && key.at.Before(until) {
				out.rows = append(out.rows, []driver.Value{key.at})
			}
		}
		slices.SortFunc(out.rows, func(a, b []driver.Value) int { return a[0].(time.Time).Compare(b[0].(time.Time)) })
	case storedCoverageSQL:
		out.columns = []string{"covered_from", "covered_until"}
		market, from, until := args[0].Value.(string), args[1].Value.(time.Time), args[2].Value.(time.Time)
		for span := range f.spans {
			if span.market == market && span.until.After(from) && span.from.Before(until) {
				out.rows = append(out.rows, []driver.Value{span.from, span.until})
			}
		}
	default:
		return nil, errors.New("unexpected query")
	}
	return out, nil
}

type valueRows struct {
	columns []string
	rows    [][]driver.Value
}

func (r *valueRows) Columns() []string { return r.columns }
func (r *valueRows) Close() error      { return nil }
func (r *valueRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

// candleServer answers /v1/candles/minutes/1 from canned rows, newest first,
// strictly before "to" and at most "count". It never opens a socket.
type candleServer struct {
	rows     map[string][]json.RawMessage
	date     time.Time // Upbit's clock
	requests []string  // "market count to"
	status   []int     // statuses answered before any candles
	// retryAfter is the Retry-After header sent with a 429 answer.
	retryAfter string
	during     func()
}

func (s *candleServer) RoundTrip(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	if r.URL.Path != "/v1/candles/minutes/1" || r.Header.Get("Authorization") != "" {
		return nil, fmt.Errorf("unexpected request %s", r.URL)
	}
	s.requests = append(s.requests, q.Get("market")+" "+q.Get("count")+" "+q.Get("to"))
	header := http.Header{"Date": {s.date.UTC().Format(http.TimeFormat)}}
	respond := func(status int, body string) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
	}
	if len(s.status) > 0 {
		status := s.status[0]
		s.status = s.status[1:]
		if status == http.StatusTooManyRequests {
			header.Set("Retry-After", s.retryAfter)
		}
		return respond(status, `{}`)
	}
	to, err := time.Parse(time.RFC3339, q.Get("to"))
	if err != nil {
		return nil, err
	}
	count, err := strconv.Atoi(q.Get("count"))
	if err != nil {
		return nil, err
	}
	page := []json.RawMessage{}
	for _, raw := range s.rows[q.Get("market")] {
		var row candleWire
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, err
		}
		if at, _ := time.Parse("2006-01-02T15:04:05", row.UTC); at.Before(to) && len(page) < count {
			page = append(page, raw)
		}
	}
	if s.during != nil {
		s.during()
	}
	body, err := json.Marshal(page)
	if err != nil {
		return nil, err
	}
	return respond(http.StatusOK, string(body))
}

// recordedCandles is the recorded KRW-BTC response: 04:17 down to 04:13.
func recordedCandles(t *testing.T) []json.RawMessage {
	t.Helper()
	raw, err := os.ReadFile("testdata/candles.json")
	if err != nil {
		t.Fatal(err)
	}
	var rows []json.RawMessage
	if err := json.Unmarshal(raw, &rows); err != nil || len(rows) != 5 {
		t.Fatalf("recorded candles: %d %v", len(rows), err)
	}
	return rows
}

func candleRow(market string, at time.Time) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"market":%q,"candle_date_time_utc":%q,"opening_price":100,"high_price":101,`+
		`"low_price":99,"trade_price":100.5,"candle_acc_trade_volume":2,"candle_acc_trade_price":201,"unit":1}`,
		market, at.Format("2006-01-02T15:04:05")))
}

var oldRow = storedCandle{"1", "2", "1", "2", "3", "4", "upbit_ws_1m", time.Date(2026, 11, 30, 4, 20, 0, 0, time.UTC)}

const testBatch = "upbit_rest_backfill_1m-test"

func testBackfill(t *testing.T, store *backfillDB, server *candleServer) backfiller {
	t.Helper()
	if server.date.IsZero() {
		server.date = fixtureMinute.Add(24 * time.Hour)
	}
	db := sql.OpenDB(store)
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	return backfiller{db: db, public: &publicClient{base: restBase, http: &http.Client{Transport: server}}}
}

// runBackfill decodes the JSON lines of one run.
func runBackfill[T any](t *testing.T, b backfiller, o backfillOptions) ([]T, error) {
	t.Helper()
	var out strings.Builder
	runErr := b.run(t.Context(), o, &out, io.Discard)
	var lines []T
	for dec := json.NewDecoder(strings.NewReader(out.String())); dec.More(); {
		var line T
		if err := dec.Decode(&line); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
	}
	return lines, runErr
}

func fillOptions(market string, from, until time.Time) backfillOptions {
	return backfillOptions{fill: true, markets: []string{market}, window: minuteWindow{from, until}, batch: testBatch}
}

func spansOf(store *backfillDB) []minuteWindow {
	var out []minuteWindow
	for span := range store.spans {
		out = append(out, minuteWindow{span.from, span.until})
	}
	slices.SortFunc(out, func(a, b minuteWindow) int { return a.from.Compare(b.from) })
	return out
}

// at(-6) is 04:13 and at(-1) is 04:18: the recorded request's window.
func TestBackfillFillsOnlyGapsFromRecordedResponse(t *testing.T) {
	store := newBackfillDB()
	store.candles[candleKey{1, at(-5)}], store.candles[candleKey{1, at(-3)}] = oldRow, oldRow
	server := &candleServer{rows: map[string][]json.RawMessage{"KRW-BTC": recordedCandles(t)}}
	b := testBackfill(t, store, server)
	started := time.Now().UTC()
	lines, err := runBackfill[fillLine](t, b, fillOptions("KRW-BTC", at(-6), at(-1)))
	if err != nil {
		t.Fatal(err)
	}
	finished := time.Now().UTC()
	want := fillLine{Market: "KRW-BTC", BatchID: testBatch, Gaps: 3, MissingMinutes: 3, Requests: 1, Inserted: 3, Receipts: true, CoverageSpans: 3}
	if len(lines) != 1 || lines[0] != want {
		t.Fatalf("report %+v", lines)
	}
	if !slices.Equal(server.requests, []string{"KRW-BTC 5 2026-11-30T04:18:00Z"}) {
		t.Fatalf("requests %v", server.requests)
	}
	if len(store.candles) != 5 || store.candles[candleKey{1, at(-5)}] != oldRow || store.candles[candleKey{1, at(-3)}] != oldRow {
		t.Fatalf("stored rows changed: %+v", store.candles)
	}
	got := store.candles[candleKey{1, at(-4)}]
	if got.received.Before(started) || got.received.After(finished) {
		t.Fatalf("source_event_at %s is not the receipt time", got.received)
	}
	got.received = time.Time{}
	if got != (storedCandle{open: "81554000", high: "81554000", low: "81517000", close: "81532000",
		base: "0.15788516", quote: "12872537.70647", source: testBatch}) {
		t.Fatalf("04:15 row %+v", got)
	}
	// Coverage is recorded for exactly the minutes searched.
	if !slices.Equal(spansOf(store), []minuteWindow{{at(-6), at(-5)}, {at(-4), at(-3)}, {at(-2), at(-1)}}) {
		t.Fatalf("coverage %v", spansOf(store))
	}
	// A second run finds nothing and asks Upbit nothing.
	lines, err = runBackfill[fillLine](t, b, fillOptions("KRW-BTC", at(-6), at(-1)))
	if err != nil || lines[0].Gaps != 0 || lines[0].Inserted != 0 || len(server.requests) != 1 {
		t.Fatalf("second run %+v %v %v", lines, server.requests, err)
	}
}

func TestBackfillDoesNotOverwriteARowWrittenDuringTheFetch(t *testing.T) {
	store := newBackfillDB()
	server := &candleServer{rows: map[string][]json.RawMessage{"KRW-BTC": recordedCandles(t)}}
	// Another writer commits 04:15 after the gap was listed.
	server.during = func() { store.candles[candleKey{1, at(-4)}] = oldRow }
	lines, err := runBackfill[fillLine](t, testBackfill(t, store, server), fillOptions("KRW-BTC", at(-6), at(-1)))
	if err != nil || lines[0].Inserted != 4 || len(store.candles) != 5 || store.candles[candleKey{1, at(-4)}] != oldRow {
		t.Fatalf("report %+v, rows %+v, error %v", lines, store.candles, err)
	}
}

func TestBackfillWritesClosedBarsOnly(t *testing.T) {
	// At 04:17:30 the 04:16 minute has been closed for under a minute.
	o, err := parseBackfill("fill", []string{"--symbols", "KRW-BTC", "--from", "2026-11-30", "--to", "2026-11-30"},
		io.Discard, at(-2).Add(30*time.Second))
	if err != nil || !o.window.until.Equal(at(-3)) {
		t.Fatalf("window %v, error %v", o.window, err)
	}
	o.window.from = at(-6)
	store := newBackfillDB()
	server := &candleServer{rows: map[string][]json.RawMessage{"KRW-BTC": recordedCandles(t)}}
	lines, err := runBackfill[fillLine](t, testBackfill(t, store, server), o)
	if err != nil || lines[0].Inserted != 3 || server.requests[0] != "KRW-BTC 3 2026-11-30T04:16:00Z" {
		t.Fatalf("report %+v %v %v", lines, server.requests, err)
	}
	for key := range store.candles {
		if !key.at.Before(at(-3)) {
			t.Fatalf("stored an unclosed minute %s", key.at)
		}
	}
	// Upbit's clock has not passed the window: nothing is stored or certified,
	// whatever this host's clock says.
	store = newBackfillDB()
	server = &candleServer{date: at(-2), rows: map[string][]json.RawMessage{"KRW-BTC": recordedCandles(t)}}
	lines, err = runBackfill[fillLine](t, testBackfill(t, store, server), fillOptions("KRW-BTC", at(-6), at(-1)))
	if !errors.Is(err, errBackfillFailed) || !strings.Contains(lines[0].Error, "closed candle window") ||
		len(store.candles) != 0 || len(store.spans) != 0 || len(server.requests) != backfillAttempts {
		t.Fatalf("report %+v, requests %d, error %v", lines, len(server.requests), err)
	}
}

func TestBackfillCoverage(t *testing.T) {
	// 04:15 had no trade: the page holds an older candle instead.
	quiet := func(t *testing.T) []json.RawMessage {
		return append(slices.Delete(recordedCandles(t), 2, 3), candleRow("KRW-BTC", at(-7)))
	}
	t.Run("a minute without trades is certified", func(t *testing.T) {
		store := newBackfillDB()
		server := &candleServer{rows: map[string][]json.RawMessage{"KRW-BTC": quiet(t)}}
		b := testBackfill(t, store, server)
		lines, err := runBackfill[fillLine](t, b, fillOptions("KRW-BTC", at(-6), at(-1)))
		if err != nil || lines[0].Inserted != 4 || lines[0].UnprovenMinutes != 0 ||
			!slices.Equal(spansOf(store), []minuteWindow{{at(-6), at(-1)}}) {
			t.Fatalf("report %+v, coverage %v, error %v", lines, spansOf(store), err)
		}
		// The receipt, not a made-up bar, closes the gap.
		if gaps, err := runBackfill[gapLine](t, b, backfillOptions{markets: []string{"KRW-BTC"}, window: minuteWindow{at(-6), at(-1)}}); err != nil || len(gaps) != 0 {
			t.Fatalf("gaps %v %v", gaps, err)
		}
	})
	t.Run("a short page that does not reach the window is not certified", func(t *testing.T) {
		store := newBackfillDB()
		server := &candleServer{rows: map[string][]json.RawMessage{"KRW-BTC": recordedCandles(t)[:2]}}
		lines, err := runBackfill[fillLine](t, testBackfill(t, store, server), fillOptions("KRW-BTC", at(-6), at(-1)))
		if err != nil || lines[0].Inserted != 2 || lines[0].UnprovenMinutes != 3 || len(store.spans) != 0 {
			t.Fatalf("report %+v, coverage %v, error %v", lines, spansOf(store), err)
		}
	})
	t.Run("a market the coverage table refuses gets candles only", func(t *testing.T) {
		store := newBackfillDB()
		server := &candleServer{rows: map[string][]json.RawMessage{"KRW-DOGE": {candleRow("KRW-DOGE", at(-4))}}}
		lines, err := runBackfill[fillLine](t, testBackfill(t, store, server), fillOptions("KRW-DOGE", at(-4), at(-3)))
		if err != nil || lines[0].Inserted != 1 || lines[0].Receipts || len(store.spans) != 0 {
			t.Fatalf("report %+v, error %v", lines, err)
		}
	})
	t.Run("refused receipts keep no candles", func(t *testing.T) {
		store := newBackfillDB()
		store.refused = true
		server := &candleServer{rows: map[string][]json.RawMessage{"KRW-BTC": recordedCandles(t)}}
		lines, err := runBackfill[fillLine](t, testBackfill(t, store, server), fillOptions("KRW-BTC", at(-6), at(-1)))
		if !errors.Is(err, errBackfillFailed) || !strings.Contains(lines[0].Error, "SQLSTATE 42501") || lines[0].Inserted != 0 || len(store.candles) != 0 {
			t.Fatalf("report %+v, rows %d, error %v", lines, len(store.candles), err)
		}
	})
}

func TestBackfillGapFinderListsMissingRanges(t *testing.T) {
	store := newBackfillDB()
	for _, minute := range []int{1, 2, 6} {
		store.candles[candleKey{1, at(minute)}] = oldRow
	}
	// Another market's rows and receipts do not close KRW-BTC gaps.
	store.candles[candleKey{2, at(4)}] = oldRow
	store.spans[storedSpan{"KRW-BTC", at(7), at(9)}] = true
	store.spans[storedSpan{"KRW-XRP", at(3), at(6)}] = true
	server := &candleServer{}
	before := maps.Clone(store.candles)
	o := backfillOptions{markets: []string{"KRW-BTC", "KRW-NONE"}, window: minuteWindow{at(0), at(10)}}
	lines, err := runBackfill[gapLine](t, testBackfill(t, store, server), o)
	want := []gapLine{{"KRW-BTC", at(0), at(1), 1}, {"KRW-BTC", at(3), at(6), 3}, {"KRW-BTC", at(9), at(10), 1}}
	// An unregistered market is reported; the others are still listed.
	if !errors.Is(err, errBackfillFailed) || !slices.Equal(lines, want) {
		t.Fatalf("gaps %+v, error %v", lines, err)
	}
	if len(server.requests) != 0 || !maps.Equal(store.candles, before) || len(store.spans) != 2 {
		t.Fatalf("the gap finder wrote or fetched: %v", server.requests)
	}
	for _, tx := range store.txs {
		if !tx.ReadOnly || sql.IsolationLevel(tx.Isolation) != sql.LevelRepeatableRead {
			t.Fatalf("transaction %+v", tx)
		}
	}
}

func TestBackfillPacksGapsIntoPages(t *testing.T) {
	gaps := []minuteWindow{{at(0), at(1)}, {at(5), at(7)}, {at(150), at(450)}, {at(900), at(901)}}
	store := newBackfillDB()
	present := map[time.Time]bool{}
	for minute := range 901 {
		present[at(minute)] = true
	}
	for _, gap := range gaps {
		for m := gap.from; m.Before(gap.until); m = m.Add(time.Minute) {
			delete(present, m)
		}
	}
	for m := range present {
		store.candles[candleKey{1, m}] = oldRow
	}
	var rows []json.RawMessage
	for minute := 900; minute >= -1; minute-- {
		rows = append(rows, candleRow("KRW-BTC", at(minute)))
	}
	server := &candleServer{date: at(2000), rows: map[string][]json.RawMessage{"KRW-BTC": rows}}
	lines, err := runBackfill[fillLine](t, testBackfill(t, store, server), fillOptions("KRW-BTC", at(0), at(901)))
	stamp := func(m int) string { return at(m).Format(time.RFC3339) }
	wantRequests := []string{"KRW-BTC 200 " + stamp(200), "KRW-BTC 200 " + stamp(400), "KRW-BTC 50 " + stamp(450), "KRW-BTC 1 " + stamp(901)}
	if err != nil || !slices.Equal(server.requests, wantRequests) || lines[0].Inserted != 304 || len(store.candles) != 901 {
		t.Fatalf("requests %v, report %+v, rows %d, error %v", server.requests, lines, len(store.candles), err)
	}
	for key, row := range store.candles {
		if (row.source == testBatch) == present[key.at] {
			t.Fatalf("minute %s has source %s", key.at, row.source)
		}
	}
}

func TestBackfillRateLimits(t *testing.T) {
	store := newBackfillDB()
	server := &candleServer{status: []int{429}, rows: map[string][]json.RawMessage{"KRW-BTC": recordedCandles(t)}}
	started := time.Now()
	lines, err := runBackfill[fillLine](t, testBackfill(t, store, server), fillOptions("KRW-BTC", at(-6), at(-1)))
	if err != nil || lines[0].Inserted != 5 || len(server.requests) != 2 || time.Since(started) < time.Second {
		t.Fatalf("429: %+v %v %v", lines, server.requests, err)
	}
	// 418 is an IP block: the run stops before the next market.
	server = &candleServer{status: []int{418}}
	o := fillOptions("KRW-BTC", at(-6), at(-1))
	o.markets = []string{"KRW-BTC", "KRW-XRP"}
	lines, err = runBackfill[fillLine](t, testBackfill(t, newBackfillDB(), server), o)
	if !errors.Is(err, errUpbitBlocked) || len(lines) != 1 || len(server.requests) != 1 {
		t.Fatalf("418: %+v %v %v", lines, server.requests, err)
	}
}

func TestParseBackfill(t *testing.T) {
	now := time.Date(2026, 12, 20, 1, 2, 3, 0, time.UTC)
	o, err := parseBackfill("fill", []string{"--symbols", "KRW-XRP, KRW-BTC,KRW-XRP", "--from", "2026-03-27", "--to", "2026-04-14"}, io.Discard, now)
	if err != nil || !o.fill || !slices.Equal(o.markets, []string{"KRW-BTC", "KRW-XRP"}) || o.batch != "upbit_rest_backfill_1m-20261220T010203Z" ||
		o.window != (minuteWindow{time.Date(2026, 3, 27, 0, 0, 0, 0, time.UTC), time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)}) {
		t.Fatalf("options %+v %v", o, err)
	}
	base := []string{"--symbols", "KRW-XRP", "--from", "2026-03-27", "--to", "2026-04-14"}
	for _, extra := range [][]string{
		{"--batch-id", "manual"}, {"--batch-id", "backfill now"}, {"--symbols", "BTC-ETH"}, {"--symbols", ""},
		{"--from", "2026-04-15"}, {"--from", "2026-12-21", "--to", "2026-12-21"}, {"stray"},
	} {
		if _, err := parseBackfill("fill", append(slices.Clone(base), extra...), io.Discard, now); err == nil {
			t.Fatalf("accepted %v", extra)
		}
	}
	if _, err := parseBackfill("gaps", append(slices.Clone(base), "--batch-id", "x-backfill"), io.Discard, now); err == nil {
		t.Fatal("gaps accepted a batch id")
	}
}
