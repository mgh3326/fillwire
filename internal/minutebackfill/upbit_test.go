package minutebackfill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

var upbitScope = Scope{"crypto", "UPBIT"}

// upbitFake serves candle rows the way /v1/candles/minutes/1 does: newest
// first, strictly before "to", at most "count". It never opens a socket.
type upbitFake struct {
	t     *testing.T
	clock *fakeClock
	rows  []upbitRow // newest first
	// answer, when set, may replace the reply to the n-th request (from 0).
	answer func(n int) (int, http.Header, bool)
	// skew is Upbit's clock minus the host's.
	skew time.Duration
	at   []time.Time
	to   []string
}

type upbitRow struct {
	at  time.Time
	raw json.RawMessage
}

func (f *upbitFake) RoundTrip(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	if r.URL.Scheme != "https" || r.URL.Host != "api.upbit.com" || r.URL.Path != "/v1/candles/minutes/1" ||
		q.Get("count") != "200" || r.Header.Get("Authorization") != "" {
		f.t.Errorf("unexpected request %s", r.URL)
	}
	n := len(f.at)
	f.at, f.to = append(f.at, f.clock.Now()), append(f.to, q.Get("to"))
	if f.answer != nil {
		if status, header, ok := f.answer(n); ok {
			header = header.Clone()
			if header == nil {
				header = http.Header{}
			}
			header.Set("Date", f.date())
			return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
		}
	}
	to, err := time.Parse(time.RFC3339, q.Get("to"))
	if err != nil {
		f.t.Fatal(err)
	}
	page := []json.RawMessage{}
	for _, row := range f.rows {
		if row.at.Before(to) && len(page) < 200 {
			page = append(page, row.raw)
		}
	}
	body, err := json.Marshal(page)
	if err != nil {
		f.t.Fatal(err)
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Date": {f.date()}}, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
}

func (f *upbitFake) date() string { return f.clock.Now().Add(f.skew).UTC().Format(http.TimeFormat) }

func syntheticRow(market string, at time.Time) upbitRow {
	return upbitRow{at, json.RawMessage(fmt.Sprintf(`{"market":%q,"candle_date_time_utc":%q,"opening_price":100.0,`+
		`"high_price":101.0,"low_price":99.0,"trade_price":100.5,"candle_acc_trade_volume":1.0E-8,"candle_acc_trade_price":0.000001005,"unit":1}`,
		market, at.Format("2006-01-02T15:04:05")))}
}

// minutes returns one row for every minute of [from, until), newest first.
func minutes(market string, from, until time.Time) []upbitRow {
	var rows []upbitRow
	for at := until.Add(-time.Minute); !at.Before(from); at = at.Add(-time.Minute) {
		rows = append(rows, syntheticRow(market, at))
	}
	return rows
}

func recorded(t *testing.T, names ...string) []upbitRow {
	t.Helper()
	var rows []upbitRow
	for _, name := range names {
		body, err := os.ReadFile("../chartapi/upbitsrc/testdata/" + name)
		if err != nil {
			t.Fatal(err)
		}
		var page []json.RawMessage
		if err := json.Unmarshal(body, &page); err != nil {
			t.Fatal(err)
		}
		for _, raw := range page {
			var wire struct {
				UTC string `json:"candle_date_time_utc"`
			}
			if err := json.Unmarshal(raw, &wire); err != nil {
				t.Fatal(err)
			}
			at, err := time.Parse("2006-01-02T15:04:05", wire.UTC)
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, upbitRow{at, raw})
		}
	}
	return rows
}

func upbitFixture(t *testing.T, now time.Time, rows []upbitRow) (*upbitFake, Environment, Source) {
	t.Helper()
	clock := &fakeClock{at: now}
	fake := &upbitFake{t: t, clock: clock, rows: rows}
	env := Environment{Calendar: testCalendar(t), Clock: clock, Sleep: clock.Sleep}
	source := Upbit(env, &http.Client{Transport: fake}, 8)
	source.Evidence[upbitScope] = Verification{"fixture", "2017-09-25"}
	return fake, env, source
}

func upbitJob(symbol, day string) Job { return Job{upbitScope, symbol, day} }

func utc(day, hour, minute, second int) time.Time {
	return time.Date(2026, 11, day, hour, minute, second, 0, time.UTC)
}

func probeOne(t *testing.T, env Environment, source Source, job Job) Manifest {
	t.Helper()
	out, err := env.Probe(t.Context(), source, []Job{job})
	if err != nil || len(out) != 1 {
		t.Fatalf("probe: %v, %v", out, err)
	}
	return out[0]
}

func TestUpbitPagingStopsAtDayStart(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	fake, env, source := upbitFixture(t, now, minutes("KRW-BTC", utc(28, 0, 0, 0), utc(31, 0, 0, 0)))
	m := probeOne(t, env, source, upbitJob("KRW-BTC", "2026-11-29"))
	want := []string{"2026-11-30T00:00:00Z", "2026-11-29T20:40:00Z", "2026-11-29T17:20:00Z", "2026-11-29T14:00:00Z",
		"2026-11-29T10:40:00Z", "2026-11-29T07:20:00Z", "2026-11-29T04:00:00Z", "2026-11-29T00:40:00Z"}
	if !slices.Equal(fake.to, want) {
		t.Fatalf("cursors: %v", fake.to)
	}
	if m.Status != "ok" || len(m.Bars) != 1440 || !m.Bars[0].TimeUTC.Equal(utc(29, 0, 0, 0)) ||
		!m.Bars[1439].TimeUTC.Equal(utc(29, 23, 59, 0)) || m.Calls != 8 || m.Pages != 8 || m.Raw != 1600 ||
		m.OtherDate != 160 || m.Oldest != "2026-11-28" || m.End != "day_start" {
		t.Fatalf("manifest: status=%s rows=%d calls=%d history=%d/%d/%d oldest=%s end=%s", m.Status, len(m.Bars),
			m.Calls, m.Pages, m.Raw, m.OtherDate, m.Oldest, m.End)
	}

	// A page ending exactly on the day's first minute needs no further request.
	fake, env, source = upbitFixture(t, now, minutes("KRW-BTC", utc(29, 0, 0, 0), utc(29, 3, 20, 0)))
	if m := probeOne(t, env, source, upbitJob("KRW-BTC", "2026-11-29")); len(fake.to) != 1 || len(m.Bars) != 200 {
		t.Fatalf("exact boundary: %v, rows %d", fake.to, len(m.Bars))
	}
}

func TestUpbitRecordedPagesKeepGapsAndExactValues(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	rows := recorded(t, "minutes_krw_moc.json")
	fake, env, source := upbitFixture(t, now, rows)
	m := probeOne(t, env, source, upbitJob("KRW-MOC", "2026-11-29"))
	// The page is short (and holds the listing's oldest row), so only the
	// empty page after it ends the walk.
	if !slices.Equal(fake.to, []string{"2026-11-30T00:00:00Z", "2026-11-29T10:05:00Z"}) || m.End != "empty_page" {
		t.Fatalf("cursors: %v end=%s", fake.to, m.End)
	}
	var want []time.Time
	for _, row := range slices.Backward(rows) {
		if row.at.Day() == 29 {
			want = append(want, row.at)
		}
	}
	var got []time.Time
	for _, bar := range m.Bars {
		got = append(got, bar.TimeUTC)
	}
	if len(want) == 0 || !slices.EqualFunc(got, want, time.Time.Equal) {
		t.Fatalf("minutes without trades must stay absent: %v / want %v", got, want)
	}
	last := m.Bars[len(m.Bars)-1]
	if last.Open != "22.10000000" || last.Source != "UPBIT" || last.Venue != "UPBIT" || last.Value == nil {
		t.Fatalf("recorded values: %+v", last)
	}

	fake, env, source = upbitFixture(t, now, recorded(t, "minutes_krw_btc_page1.json", "minutes_krw_btc_page2.json"))
	m = probeOne(t, env, source, upbitJob("KRW-BTC", "2026-11-30"))
	if len(fake.to) != 1 || len(m.Bars) != 180 || !m.Bars[0].TimeUTC.Equal(utc(30, 0, 0, 0)) || m.OtherDate != 20 {
		t.Fatalf("recorded BTC day: cursors=%v rows=%d other=%d", fake.to, len(m.Bars), m.OtherDate)
	}
}

func TestUpbitExcludesFormingBarsAndOpenDays(t *testing.T) {
	rows := minutes("KRW-BTC", utc(29, 11, 0, 0), utc(29, 12, 1, 0))
	fake, env, source := upbitFixture(t, utc(29, 12, 0, 30), rows)
	// A host running slow: Upbit has closed the day, the host has not reached 12:01.
	fake.skew = 12 * time.Hour
	h := source.read(t.Context(), upbitJob("KRW-BTC", "2026-11-29"))
	if h.Err != nil || len(h.Bars) != 60 || !h.Bars[59].TimeUTC.Equal(utc(29, 11, 59, 0)) {
		t.Fatalf("the 12:00 bar is still forming: %v, rows %d", h.Err, len(h.Bars))
	}

	// The day is saved only once its last bar has closed; until then it stays
	// retryable and costs no request.
	for _, tc := range []struct {
		now    time.Time
		status string
	}{{utc(29, 12, 0, 0), "error"}, {utc(30, 0, 0, 9), "error"}, {utc(30, 0, 0, 10), "ok"}} {
		fake, env, source = upbitFixture(t, tc.now, rows)
		m := probeOne(t, env, source, upbitJob("KRW-BTC", "2026-11-29"))
		if m.Status != tc.status || (tc.status == "error") != (len(fake.to) == 0 && m.End == "day_not_closed") {
			t.Fatalf("at %s: status=%s end=%s requests=%d", tc.now, m.Status, m.End, len(fake.to))
		}
	}
}

func TestUpbitRerunSkipsStoredAndEmptyDays(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	fake, env, source := upbitFixture(t, now, minutes("KRW-BTC", utc(29, 0, 0, 0), utc(29, 1, 0, 0)))
	store := &memoryStore{}
	opts := RunOptions{Jobs: []Job{upbitJob("KRW-BTC", "2026-11-28"), upbitJob("KRW-BTC", "2026-11-29")},
		Sources: []Source{source}, Batch: "fixture-backfill", CrossCheck: 2}
	first, err := env.Run(t.Context(), store, opts)
	if err != nil || first.Completed != 2 || len(first.Excluded) != 0 ||
		store.attempts[0].Status != "empty" || store.attempts[1].Status != "ok" {
		t.Fatalf("first run: %+v, %v", first, err)
	}
	requests := len(fake.to)
	second, err := env.Run(t.Context(), store, opts)
	if err != nil || second.Skipped != 2 || second.Completed != 0 || len(fake.to) != requests || len(store.attempts) != 2 {
		t.Fatalf("rerun: %+v, %v, requests %d -> %d", second, err, requests, len(fake.to))
	}
}

func TestUpbitRateIsPacedAcrossJobs(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	fake, env, source := upbitFixture(t, now, minutes("KRW-BTC", utc(27, 0, 0, 0), utc(30, 0, 0, 0)))
	_, err := env.Run(t.Context(), &memoryStore{}, RunOptions{
		Jobs:    []Job{upbitJob("KRW-BTC", "2026-11-28"), upbitJob("KRW-BTC", "2026-11-29")},
		Sources: []Source{source}, Batch: "fixture-backfill", CrossCheck: 2})
	if err != nil || len(fake.at) != 16 {
		t.Fatalf("run: %v, requests %d", err, len(fake.at))
	}
	for i := 1; i < len(fake.at); i++ {
		// 8 per second; a nanosecond of float rounding is allowed.
		if gap := fake.at[i].Sub(fake.at[i-1]); gap < time.Second/8-time.Microsecond {
			t.Fatalf("request %d came %s after the previous one", i, gap)
		}
	}
}

func TestUpbitBacksOffWhenRateLimited(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	rows := minutes("KRW-BTC", utc(29, 0, 0, 0), utc(29, 1, 0, 0))
	exhausted := http.Header{"Remaining-Req": {"group=candles; min=600; sec=0"}}
	for _, tc := range []struct {
		name    string
		status  int
		header  http.Header
		refused int
		waits   []time.Duration // least gap after each refused request
		ok      bool
	}{
		// The budget's exponential delay has up to 20% jitter.
		{"exponential", 429, nil, 3, []time.Duration{800 * time.Millisecond, 1600 * time.Millisecond, 3200 * time.Millisecond}, true},
		{"remaining-req", 429, exhausted, 1, []time.Duration{time.Second}, true},
		{"retry-after", 429, http.Header{"Retry-After": {"90"}}, 1, []time.Duration{90 * time.Second}, true},
		{"blocked", 418, http.Header{"Retry-After": {"5"}}, 1, []time.Duration{time.Minute}, true},
		{"blocked for longer", 418, http.Header{"Retry-After": {"600"}}, 1, []time.Duration{10 * time.Minute}, true},
		// The fake's Date is the fixture clock, so this is ten minutes on.
		{"blocked until a date", 418, http.Header{"Retry-After": {now.Add(10 * time.Minute).Format(http.TimeFormat)}}, 1,
			[]time.Duration{9*time.Minute + 59*time.Second}, true},
		{"gives up", 429, nil, 100, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake, env, source := upbitFixture(t, now, rows)
			fake.answer = func(n int) (int, http.Header, bool) { return tc.status, tc.header, n < tc.refused }
			m := probeOne(t, env, source, upbitJob("KRW-BTC", "2026-11-29"))
			if !tc.ok {
				if m.Status != "error" || m.End != "rate_limited" || len(fake.at) != upbitAttempts || m.Calls != upbitAttempts || len(m.Bars) != 0 {
					t.Fatalf("status=%s end=%s requests=%d calls=%d", m.Status, m.End, len(fake.at), m.Calls)
				}
				return
			}
			// The data page reaches 00:00, so it alone follows the refusals.
			if m.Status != "ok" || len(m.Bars) != 60 || m.Calls != tc.refused+1 {
				t.Fatalf("status=%s end=%s rows=%d calls=%d", m.Status, m.End, len(m.Bars), m.Calls)
			}
			for i, least := range tc.waits {
				if gap := fake.at[i+1].Sub(fake.at[i]); gap < least {
					t.Fatalf("retry %d after %s, want at least %s", i+1, gap, least)
				}
			}
		})
	}
}

func TestUpbitHonorsSpentSecondAndBlockAcrossJobs(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	fake, _, source := upbitFixture(t, now, nil)
	// A successful page that used the last request of its second.
	fake.answer = func(n int) (int, http.Header, bool) {
		if n == 0 {
			return 200, http.Header{"Remaining-Req": {"group=candles; min=600; sec=0"}}, true
		}
		return 0, nil, false
	}
	source.read(t.Context(), upbitJob("KRW-BTC", "2026-11-28"))
	source.read(t.Context(), upbitJob("KRW-BTC", "2026-11-29"))
	if len(fake.at) != 2 || fake.at[1].Sub(fake.at[0]) < time.Second {
		t.Fatalf("requests %v", fake.at)
	}
}

func TestUpbitRefusesACursorThatDoesNotMoveBack(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	clock := &fakeClock{at: now}
	row := syntheticRow("KRW-BTC", utc(30, 0, 0, 0))
	source := Upbit(Environment{Clock: clock, Sleep: clock.Sleep}, &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Date": {now.Format(http.TimeFormat)}},
			Body: io.NopCloser(strings.NewReader("[" + string(row.raw) + "]"))}, nil
	})}, 8)
	h := source.read(t.Context(), upbitJob("KRW-BTC", "2026-11-29"))
	if h.Err == nil || h.End != "invalid_cursor" || len(h.Bars) != 0 {
		t.Fatalf("history: %+v", h)
	}
}

func TestUpbitJobsAreKRWMarketsByUTCDay(t *testing.T) {
	from, to, err := upbitJob("KRW-1INCH", "2026-11-29").Bounds()
	if err != nil || !from.Equal(utc(29, 0, 0, 0)) || !to.Equal(utc(30, 0, 0, 0)) {
		t.Fatalf("bounds %s %s %v", from, to, err)
	}
	for _, symbol := range []string{"BTC-ETH", "USDT-BTC", "KRW-", "krw-btc", "005930"} {
		if _, _, err := upbitJob(symbol, "2026-11-29").Bounds(); err == nil {
			t.Fatalf("accepted %q", symbol)
		}
	}
}

func TestUpbitPostgresRowsAndManifest(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	_, env, source := upbitFixture(t, now, minutes("KRW-BTC", utc(29, 0, 0, 0), utc(29, 0, 2, 0)))
	r, err := env.reader(source)
	if err != nil {
		t.Fatal(err)
	}
	m := r.manifest(t.Context(), upbitJob("KRW-BTC", "2026-11-29"), "fixture-backfill")
	tx := &fakeTx{}
	if err := (&Postgres{fakeDB{tx: tx}}).Save(t.Context(), m); err != nil || !tx.committed || len(tx.executions) != 3 {
		t.Fatalf("save: %v, statements %d", err, len(tx.executions))
	}
	bars := tx.executions[1]
	if !strings.HasPrefix(bars.query, "INSERT INTO crypto_minute_bars (") ||
		!strings.HasSuffix(bars.query, "ON CONFLICT (venue, market, symbol, time_utc) DO NOTHING") {
		t.Fatalf("bar statement: %s", bars.query)
	}

	// Every column exists in barlab's table, every required one is written
	// (first_received_at keeps its database default) and every value encodes.
	schema, err := os.ReadFile("testdata/crypto_schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	types := map[string]uint32{"text": pgtype.TextOID, "timestamptz": pgtype.TimestamptzOID,
		"numeric": pgtype.NumericOID, "bigint": pgtype.Int8OID}
	codec := pgtype.NewMap()
	row := toMap(cryptoInsert.columns, bars.args[:len(cryptoInsert.columns)])
	declared := 0
	for line := range strings.SplitSeq(string(schema), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || types[strings.TrimSuffix(fields[1], ",")] == 0 {
			continue
		}
		column := fields[0]
		value, written := row[column]
		if !written {
			if strings.Contains(line, "NOT NULL") && !strings.Contains(line, "DEFAULT") {
				t.Fatalf("required column %s is not written", column)
			}
			continue
		}
		declared++
		oid, format := types[strings.TrimSuffix(fields[1], ",")], int16(pgtype.BinaryFormatCode)
		if _, ok := value.(string); ok {
			format = pgtype.TextFormatCode // as pgx sends a Go string
		}
		if _, err := codec.Encode(oid, format, value, nil); err != nil {
			t.Fatalf("%s: %v", column, err)
		}
	}
	if declared != len(cryptoInsert.columns) {
		t.Fatalf("matched %d of %d columns", declared, len(cryptoInsert.columns))
	}
	if row["venue"] != "UPBIT" || row["market"] != "KRW" || row["symbol"] != "KRW-BTC" || row["open"] != "100.0" ||
		row["volume"] != "1.0E-8" || row["quote_volume"] != "0.000001005" || row["trade_count"] != nil ||
		row["source"] != "UPBIT_REST" || !row["fetched_at"].(time.Time).Equal(now) {
		t.Fatalf("bar row: %v", row)
	}

	manifest := toMap(manifestInsert.columns, tx.executions[2].args)
	var params map[string]string
	if err := json.Unmarshal(manifest["params"].([]byte), &params); err != nil {
		t.Fatal(err)
	}
	digest, bytes, err := m.checksum()
	if err != nil {
		t.Fatal(err)
	}
	first, err := json.Marshal(m.Bars[0].Row())
	if err != nil {
		t.Fatal(err)
	}
	if manifest["source"] != "UPBIT" || manifest["tr_id"] != "candles/minutes/1" || manifest["venue"] != "UPBIT" ||
		manifest["status"] != "ok" || manifest["rows"] != 2 || manifest["rows_inserted"] != int64(1) ||
		manifest["sha256"] != digest || manifest["bytes"] != bytes || string(manifest["segments"].([]byte)) != "{}" ||
		manifest["null_value"] != 0 || manifest["adjustment_basis"] != "UNADJUSTED" ||
		params["market"] != "crypto" || params["sha256_basis"] != "canonical_bar_jsonl" || params["verified_evidence"] != "fixture" {
		t.Fatalf("manifest: %v / %v", manifest, params)
	}
	if string(first) != `{"time_utc":"2026-11-29T00:00:00Z","session_date":"2026-11-29","symbol":"KRW-BTC","venue":"UPBIT",`+
		`"session_segment":"","source":"UPBIT","open":"100.0","high":"101.0","low":"99.0","close":"100.5",`+
		`"volume":"1.0E-8","value":"0.000001005"}` || bytes != int64(2*(len(first)+1)) {
		t.Fatalf("canonical row %s, bytes %s", first, strconv.FormatInt(bytes, 10))
	}
}

func TestUpbitCancelledWaitStops(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	fake, env, source := upbitFixture(t, now, nil)
	env.Sleep = func(context.Context, time.Duration) error { return context.Canceled }
	source = Upbit(env, &http.Client{Transport: fake}, 8)
	fake.answer = func(int) (int, http.Header, bool) { return 418, http.Header{"Retry-After": {"60"}}, true }
	h := source.read(t.Context(), upbitJob("KRW-BTC", "2026-11-29"))
	if !errors.Is(h.Err, context.Canceled) || len(fake.at) != 1 {
		t.Fatalf("history: %+v, requests %d", h, len(fake.at))
	}
}

func TestUpbitFailedDayLeavesNoPartialRows(t *testing.T) {
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	fake, env, source := upbitFixture(t, now, minutes("KRW-BTC", utc(29, 0, 0, 0), utc(30, 0, 0, 0)))
	// The first page arrives, the second request fails.
	fake.answer = func(n int) (int, http.Header, bool) { return 500, nil, n == 1 }
	m := probeOne(t, env, source, upbitJob("KRW-BTC", "2026-11-29"))
	row, err := manifestValues(m, 0)
	if err != nil {
		t.Fatal(err)
	}
	manifest := toMap(manifestInsert.columns, row)
	if m.Status != "error" || m.End != "request_failed" || m.Calls != 2 || manifest["rows"] != 0 ||
		manifest["first_bar"] != nil || manifest["last_bar"] != nil || manifest["sha256"] != nil {
		t.Fatalf("status=%s end=%s manifest=%v", m.Status, m.End, manifest)
	}
}

func TestUpbitHostClockAloneDoesNotCloseADay(t *testing.T) {
	rows := minutes("KRW-BTC", utc(29, 23, 0, 0), utc(30, 0, 0, 0))
	job := upbitJob("KRW-BTC", "2026-11-29")
	store := &memoryStore{}
	// The host says the day is 10 s over; Upbit is still inside 23:59.
	fake, env, source := upbitFixture(t, utc(30, 0, 0, 10), rows)
	fake.skew = -11 * time.Second
	opts := RunOptions{Jobs: []Job{job}, Sources: []Source{source}, Batch: "fixture-backfill", CrossCheck: 2}
	if _, err := env.Run(t.Context(), store, opts); err != nil {
		t.Fatal(err)
	}
	m := store.attempts[0]
	if m.Status != "error" || m.End != "day_not_closed" || len(m.Bars) != 0 || len(fake.to) != 1 {
		t.Fatalf("unproven day: status=%s end=%s rows=%d requests=%d", m.Status, m.End, len(m.Bars), len(fake.to))
	}
	if done, err := store.Done(t.Context(), job); err != nil || done {
		t.Fatalf("an unproven day must stay retryable: %v %v", done, err)
	}
	// An empty page proves nothing either.
	fake, env, source = upbitFixture(t, utc(30, 0, 0, 10), nil)
	fake.skew = -11 * time.Second
	if m := probeOne(t, env, source, job); m.Status != "error" {
		t.Fatalf("unproven empty day: %s", m.Status)
	}

	// Once Upbit's clock has passed the margin the same day is read.
	_, env, source = upbitFixture(t, utc(30, 0, 0, 10), rows)
	opts.Sources = []Source{source}
	if summary, err := env.Run(t.Context(), store, opts); err != nil || summary.Completed != 1 || store.attempts[1].Status != "ok" {
		t.Fatalf("retry: %+v %v", summary, err)
	}

	// A response without a Date proves nothing.
	clock := &fakeClock{at: utc(30, 1, 0, 0)}
	bare := Upbit(Environment{Clock: clock, Sleep: clock.Sleep}, &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("[]"))}, nil
	})}, 8)
	if h := bare.read(t.Context(), job); h.Err == nil || h.End != "day_not_closed" {
		t.Fatalf("no Date: %+v", h)
	}
}

func TestUpbitBlockWithoutExpiryStopsTheRun(t *testing.T) {
	for _, header := range []http.Header{
		nil,
		{"Retry-After": {"soon"}},
		{"Retry-After": {"0"}},
		{"Retry-After": {"172800"}},
		// Would overflow a duration if taken as seconds.
		{"Retry-After": {"-9999999999"}},
	} {
		now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
		fake, env, source := upbitFixture(t, now, nil)
		fake.answer = func(int) (int, http.Header, bool) { return 418, header, true }
		store := &memoryStore{}
		_, err := env.Run(t.Context(), store, RunOptions{
			Jobs:    []Job{upbitJob("KRW-BTC", "2026-11-28"), upbitJob("KRW-BTC", "2026-11-29")},
			Sources: []Source{source}, Batch: "fixture-backfill", CrossCheck: 2})
		if !errors.Is(err, ErrUpbitBlocked) || len(fake.at) != 1 || len(store.attempts) != 1 || store.attempts[0].End != "upbit_blocked" {
			t.Fatalf("%v: err=%v requests=%d manifests=%d", header, err, len(fake.at), len(store.attempts))
		}
		// Probe keeps going through its samples, without another request.
		if m := probeOne(t, env, source, upbitJob("KRW-BTC", "2026-11-27")); m.End != "upbit_blocked" || len(fake.at) != 1 {
			t.Fatalf("after the block: end=%s requests=%d", m.End, len(fake.at))
		}
	}
}

func TestUpbitBlockedTextClaimsNoHeaderState(t *testing.T) {
	var texts []string
	for _, tc := range []struct {
		header   http.Header
		requests int
	}{
		{nil, 1},
		{http.Header{"Retry-After": {"1"}}, upbitAttempts},
	} {
		fake, env, source := upbitFixture(t, time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC), nil)
		fake.answer = func(int) (int, http.Header, bool) { return http.StatusTeapot, tc.header, true }
		_, err := env.Run(t.Context(), &memoryStore{}, RunOptions{
			Jobs: []Job{upbitJob("KRW-BTC", "2026-11-28")}, Sources: []Source{source}, Batch: "fixture", CrossCheck: 1})
		if !errors.Is(err, ErrUpbitBlocked) || len(fake.at) != tc.requests {
			t.Fatalf("%v: err=%v requests=%d", tc.header, err, len(fake.at))
		}
		texts = append(texts, err.Error())
	}
	if texts[0] != texts[1] || !strings.Contains(texts[0], "418") || strings.Contains(texts[0], "Retry-After") {
		t.Fatalf("error texts: %q", texts)
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (failingBody) Close() error             { return nil }

func TestUpbitBodyReadFailureBacksOffTheNextJob(t *testing.T) {
	clock := &fakeClock{at: time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)}
	var at []time.Time
	env := Environment{Calendar: testCalendar(t), Clock: clock, Sleep: clock.Sleep}
	source := Upbit(env, &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
		at = append(at, clock.Now())
		header := http.Header{"Date": {clock.Now().Format(http.TimeFormat)}}
		if len(at) == 1 {
			return &http.Response{StatusCode: 200, Header: header, Body: failingBody{}}, nil
		}
		return &http.Response{StatusCode: 200, Header: header, Body: io.NopCloser(strings.NewReader("[]"))}, nil
	})}, 8)
	source.Evidence[upbitScope] = Verification{"fixture", "2017-09-25"}
	store := &memoryStore{}
	out, err := env.Run(t.Context(), store, RunOptions{
		Jobs:    []Job{upbitJob("KRW-BTC", "2026-11-28"), upbitJob("KRW-BTC", "2026-11-29")},
		Sources: []Source{source}, Batch: "fixture-backfill", CrossCheck: 2})
	if err != nil || out.Failed != 1 || out.Completed != 1 || len(at) != 2 {
		t.Fatalf("run: %+v %v, requests %d", out, err, len(at))
	}
	// The transport backoff (1 s less jitter), not the 125 ms request spacing.
	if gap := at[1].Sub(at[0]); gap < 800*time.Millisecond {
		t.Fatalf("next request after %s", gap)
	}
}

func TestUpbitRetryExhaustion(t *testing.T) {
	for _, tc := range []struct {
		status int
		reason string
	}{
		{http.StatusTeapot, "upbit_blocked"},
		{http.StatusTooManyRequests, "rate_limited"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
			fake, env, source := upbitFixture(t, now, nil)
			fake.answer = func(n int) (int, http.Header, bool) {
				return tc.status, http.Header{"Retry-After": {"1"}}, n < upbitAttempts
			}
			first := upbitJob("KRW-BTC", "2026-11-28")
			next := upbitJob("KRW-BTC", "2026-11-29")
			store := &memoryStore{}
			out, err := env.Run(t.Context(), store, RunOptions{
				Jobs: []Job{first, next}, Sources: []Source{source}, Batch: "fixture", CrossCheck: 1,
			})
			if out.Failed != 1 || written(t, store, first).Reason != tc.reason {
				t.Errorf("first day: summary=%+v reason=%s", out, written(t, store, first).Reason)
			}
			if tc.status == http.StatusTeapot {
				done, doneErr := store.Done(t.Context(), next)
				if !errors.Is(err, ErrUpbitBlocked) || doneErr != nil || done || len(fake.at) != upbitAttempts || len(store.attempts) != 1 {
					t.Fatalf("ban: err=%v requests=%d manifests=%d next done=%t (%v)", err, len(fake.at), len(store.attempts), done, doneErr)
				}
			} else if err != nil || out.Completed != 1 || len(fake.at) != upbitAttempts+1 || written(t, store, next).Status != "empty" {
				t.Fatalf("throttle: err=%v requests=%d summary=%+v", err, len(fake.at), out)
			}
		})
	}
}
