package krcandles

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func calendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	c, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func kstAt(t *testing.T, raw string) time.Time {
	t.Helper()
	at, err := time.ParseInLocation("2006-01-02 15:04:05", raw, kst.Zone)
	if err != nil {
		t.Fatal(err)
	}
	return at.UTC()
}

func strp(s string) *string { return &s }

func bar(t *testing.T, venue, start, segment, volume string) marketminute.Bar {
	t.Helper()
	at := kstAt(t, start)
	local := at.In(kst.Zone)
	return marketminute.Bar{
		TimeUTC:        at,
		SessionDate:    time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC),
		Symbol:         "005930",
		Venue:          venue,
		SessionSegment: segment,
		Source:         SourceKIS,
		Open:           "100", High: "101", Low: "99", Close: "100.5",
		Volume: volume,
		Value:  strp("1000"),
	}
}

// fakeTable models the two tables' INSERT semantics for genuine receipts: the
// UNIQUE key keeps the stored receipt, and the revision INSERT ... SELECT
// filter. The legacy-row attachment is SQL only
// (TestInsertStatementTargetsThePublicStore).
type fakeTable struct {
	rows      map[string]storedRow
	revisions map[string][]any
	failOn    string
	began     int
	commits   int
	rollbacks int
}

type storedRow struct {
	retrieved time.Time
	batch     string
	args      []any
}

func newFakeTable() *fakeTable {
	return &fakeTable{rows: map[string]storedRow{}, revisions: map[string][]any{}}
}

func key(at time.Time, symbol, venue string) string {
	return at.UTC().Format(time.RFC3339) + "|" + symbol + "|" + venue
}

func (f *fakeTable) Begin(context.Context) (Tx, error) {
	f.began++
	return &fakeTx{table: f, pendingRows: map[string]storedRow{}, pendingRevs: map[string][]any{}}, nil
}

type fakeTx struct {
	table       *fakeTable
	pendingRows map[string]storedRow
	pendingRevs map[string][]any
}

func (tx *fakeTx) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	if tx.table.failOn != "" && strings.Contains(sql, tx.table.failOn) {
		return 0, errors.New("boom")
	}
	switch sql {
	case insertSQL, backfillInsertSQL:
		k := key(args[0].(time.Time), args[2].(string), args[3].(string))
		if row, ok := tx.table.rows[k]; ok {
			if sql == backfillInsertSQL && strings.Contains(sql, "receipt_ohlcv = jsonb_build_array") &&
				strings.HasPrefix(row.batch, "backfill-seed-") && row.args[11] == nil && args[11] != nil &&
				reflect.DeepEqual(row.args[6:11], args[6:11]) {
				row.args = slices.Clone(row.args)
				row.args[11] = args[11]
				row.batch = strings.TrimPrefix(row.batch, "backfill-seed-")
				row.args[13] = row.batch
				tx.pendingRows[k] = row
				return 1, nil
			}
			return 0, nil
		}
		if _, ok := tx.pendingRows[k]; ok {
			return 0, nil
		}
		tx.pendingRows[k] = storedRow{retrieved: args[12].(time.Time), batch: args[13].(string), args: args}
		return 1, nil
	case revisionSQL:
		k := key(args[0].(time.Time), args[1].(string), args[2].(string))
		stored, ok := tx.table.rows[k]
		if !ok {
			return 0, nil
		}
		batch := strings.ToLower(stored.batch)
		if !stored.retrieved.Before(args[10].(time.Time)) || strings.Contains(batch, "backfill") || strings.HasPrefix(batch, "promote-") {
			return 0, nil
		}
		if _, done := tx.table.revisions[k]; done {
			return 0, nil
		}
		tx.pendingRevs[k] = args
		return 1, nil
	}
	return 0, errors.New("unexpected statement")
}

func (tx *fakeTx) Commit(context.Context) error {
	for k, v := range tx.pendingRows {
		tx.table.rows[k] = v
	}
	for k, v := range tx.pendingRevs {
		tx.table.revisions[k] = v
	}
	tx.table.commits++
	return nil
}

func (tx *fakeTx) Rollback(context.Context) error {
	tx.table.rollbacks++
	return nil
}

func clockAt(at time.Time) func() time.Time { return func() time.Time { return at } }

// The insert writes the public store with its column names and ends with the
// hk 8715 bridge's KR conflict clause (auto_trader 407635618,
// 20261211_hk8715_public_minutes.py, placeholders filled in). The revision
// reads its first receipt from the same store and writes the public revisions table (hk 8716).
func TestInsertStatementTargetsThePublicStore(t *testing.T) {
	const bridgeConflict = `ON CONFLICT (time, symbol, venue) DO UPDATE SET
	    session_date_kst = EXCLUDED.session_date_kst, session_segment = EXCLUDED.session_segment,
	    source = EXCLUDED.source, retrieved_at = EXCLUDED.retrieved_at,
	    batch_id = EXCLUDED.batch_id,
	    receipt_ohlcv = jsonb_build_array(
	        EXCLUDED.open, EXCLUDED.high, EXCLUDED.low,
	        EXCLUDED.close, EXCLUDED.volume, EXCLUDED.value
	    )
	WHERE kr_candles_1m.batch_id IS NULL
	   OR ((kr_candles_1m.batch_id ILIKE '%backfill%' OR kr_candles_1m.batch_id ILIKE 'promote-%')
	       AND EXCLUDED.batch_id NOT ILIKE '%backfill%'
	       AND EXCLUDED.batch_id NOT ILIKE 'promote-%')`
	squash := func(sql string) string { return strings.Join(strings.Fields(sql), " ") }
	insert := squash(insertSQL)
	if want := "INSERT INTO public.kr_candles_1m (time, session_date_kst, symbol, venue, session_segment, source, open, high, low, close, volume, value, retrieved_at, batch_id) VALUES"; !strings.HasPrefix(insert, want) {
		t.Fatalf("insert SQL does not start with %q:\n%s", want, insertSQL)
	}
	if !strings.HasSuffix(insert, squash(bridgeConflict)) {
		t.Fatalf("conflict clause differs from the hk 8715 bridge:\n%s", insertSQL)
	}
	if strings.Contains(insert, "research.") || strings.Contains(insert, "time_utc") || strings.Contains(insert, "DELETE") {
		t.Fatalf("insert SQL:\n%s", insertSQL)
	}
	revision := squash(revisionSQL)
	for _, want := range []string{
		"INSERT INTO public.kr_auction_minute_revisions (time_utc, symbol, venue,",
		"SELECT time, symbol, venue,",
		"FROM public.kr_candles_1m WHERE (time, symbol, venue) = ($1::timestamptz, $2::text, $3::text)",
		"ON CONFLICT (time_utc, symbol, venue) DO NOTHING",
	} {
		if !strings.Contains(revision, want) {
			t.Fatalf("revision SQL lacks %q:\n%s", want, revisionSQL)
		}
	}
}

func TestInsertIsFirstReceiptOnly(t *testing.T) {
	table := newFakeTable()
	first := kstAt(t, "2026-11-30 10:06:00")
	w, err := NewPGWriter(table, calendar(t), clockAt(first))
	if err != nil {
		t.Fatal(err)
	}
	read := Read{ObservedBefore: first, Bars: []marketminute.Bar{
		bar(t, VenueKRX, "2026-11-30 10:03:00", marketminute.SegmentKRXRegular, "10"),
		bar(t, VenueKRX, "2026-11-30 10:04:00", marketminute.SegmentKRXRegular, "10"),
	}, Revise: true}
	got, err := w.WriteRead(context.Background(), read, "fillwire-minutes-kr-a")
	if err != nil || got.Inserted != 2 || got.AlreadyPresent != 0 {
		t.Fatalf("first write = %+v, %v", got, err)
	}
	// A re-read later with different numbers never changes the stored row.
	w.clock = clockAt(first.Add(5 * time.Minute))
	read.Bars[0].Close = "999"
	got, err = w.WriteRead(context.Background(), read, "fillwire-minutes-kr-b")
	if err != nil || got.Inserted != 0 || got.AlreadyPresent != 2 || got.RevisionsOffered != 0 {
		t.Fatalf("second write = %+v, %v", got, err)
	}
	stored := table.rows[key(read.Bars[0].TimeUTC, "005930", "KRX")]
	if !stored.retrieved.Equal(first) || stored.batch != "fillwire-minutes-kr-a" || stored.args[9] != "100.5" {
		t.Fatalf("stored row changed: %+v", stored)
	}
	if table.commits != 2 || table.rollbacks != 0 {
		t.Fatalf("commits %d rollbacks %d", table.commits, table.rollbacks)
	}
}

func TestAuctionRevision(t *testing.T) {
	cases := []struct {
		name      string
		stored    string // bar start of the stored first receipt
		observed  string // observation of the re-read
		venue     string
		volume    string
		batch     string
		day       string
		wantRev   int
		wantOffer int
	}{
		{name: "opening auction re-read in window", stored: "08:59:00", observed: "09:06:00", venue: VenueKRX, volume: "5", batch: "fillwire-minutes-kr-x", wantRev: 1, wantOffer: 1},
		{name: "09:00 bar is inclusive", stored: "09:00:00", observed: "09:29:59", venue: VenueKRX, volume: "5", batch: "session-minutes-kr-x", wantRev: 1, wantOffer: 1},
		{name: "09:01 bar is outside", stored: "09:01:00", observed: "09:06:00", venue: VenueKRX, volume: "5", batch: "x"},
		{name: "observed before 09:05", stored: "08:59:00", observed: "09:04:59", venue: VenueKRX, volume: "5", batch: "x"},
		{name: "observed at 09:30", stored: "08:59:00", observed: "09:30:00", venue: VenueKRX, volume: "5", batch: "x"},
		{name: "closing auction 15:30 inclusive", stored: "15:30:00", observed: "15:35:00", venue: VenueKRX, volume: "5", batch: "x", wantRev: 1, wantOffer: 1},
		{name: "closing auction 15:19", stored: "15:19:00", observed: "15:59:00", venue: VenueKRX, volume: "5", batch: "x", wantRev: 1, wantOffer: 1},
		{name: "15:18 outside", stored: "15:18:00", observed: "15:40:00", venue: VenueKRX, volume: "5", batch: "x"},
		{name: "closing read at 16:05 revises 15:30", stored: "15:30:00", observed: "16:05:00", venue: VenueKRX, volume: "5", batch: "fillwire-minutes-kr-x", wantRev: 1, wantOffer: 1},
		{name: "closing read at 16:34 still revises 15:30", stored: "15:30:00", observed: "16:34:59", venue: VenueKRX, volume: "5", batch: "fillwire-minutes-kr-x", wantRev: 1, wantOffer: 1},
		{name: "closing read revises only 15:30", stored: "15:19:00", observed: "16:05:00", venue: VenueKRX, volume: "5", batch: "x"},
		{name: "16:04 has no window", stored: "15:30:00", observed: "16:04:00", venue: VenueKRX, volume: "5", batch: "x"},
		{name: "16:35 is outside", stored: "15:30:00", observed: "16:35:00", venue: VenueKRX, volume: "5", batch: "x"},
		{name: "zero volume", stored: "15:30:00", observed: "15:40:00", venue: VenueKRX, volume: "0", batch: "x"},
		{name: "NTX never revised", stored: "15:19:00", observed: "15:40:00", venue: VenueNTX, volume: "5", batch: "x"},
		{name: "backfill receipt kept", stored: "15:30:00", observed: "15:40:00", venue: VenueKRX, volume: "5", batch: "toss-BACKFILL-1", wantOffer: 1},
		{name: "promotion receipt kept", stored: "15:30:00", observed: "15:40:00", venue: VenueKRX, volume: "5", batch: "Promote-2026", wantOffer: 1},
		{name: "holiday", stored: "15:30:00", observed: "15:40:00", venue: VenueKRX, volume: "5", batch: "x", day: "2026-12-25"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			day := tc.day
			if day == "" {
				day = "2026-11-30"
			}
			table := newFakeTable()
			segment := marketminute.SegmentKRXRegular
			if tc.venue == VenueNTX {
				segment = marketminute.SegmentNXTOverlap
			}
			if day == "2026-12-25" {
				segment = marketminute.SegmentUnknown
			}
			b := bar(t, tc.venue, day+" "+tc.stored, segment, tc.volume)
			storedAt := b.TimeUTC.Add(70 * time.Second)
			table.rows[key(b.TimeUTC, b.Symbol, b.Venue)] = storedRow{retrieved: storedAt, batch: tc.batch}
			observed := kstAt(t, day+" "+tc.observed)
			w, _ := NewPGWriter(table, calendar(t), clockAt(observed.Add(time.Second)))
			got, err := w.WriteRead(context.Background(), Read{ObservedBefore: observed, Bars: []marketminute.Bar{b}, Revise: true}, "fillwire-minutes-kr-r")
			if err != nil {
				t.Fatal(err)
			}
			if got.RevisionsInserted != tc.wantRev || got.RevisionsOffered != tc.wantOffer || got.AlreadyPresent != 1 {
				t.Fatalf("result %+v, want revisions %d offered %d", got, tc.wantRev, tc.wantOffer)
			}
			if tc.wantRev == 1 {
				rev := table.revisions[key(b.TimeUTC, b.Symbol, b.Venue)]
				if rev[6] != "100.5" || !rev[9].(time.Time).Equal(observed.Add(time.Second)) || !rev[10].(time.Time).Equal(observed) {
					t.Fatalf("revision args %v", rev)
				}
			}
		})
	}
}

func TestRevisionNeedsReviseFlagAndOlderReceipt(t *testing.T) {
	table := newFakeTable()
	b := bar(t, VenueKRX, "2026-11-30 08:59:00", marketminute.SegmentUnknown, "5")
	observed := kstAt(t, "2026-11-30 09:10:00")
	table.rows[key(b.TimeUTC, b.Symbol, b.Venue)] = storedRow{retrieved: observed.Add(time.Second), batch: "x"}
	w, _ := NewPGWriter(table, calendar(t), clockAt(observed))
	got, _ := w.WriteRead(context.Background(), Read{ObservedBefore: observed, Bars: []marketminute.Bar{b}, Revise: true}, "b")
	if got.RevisionsInserted != 0 || got.RevisionsOffered != 1 {
		t.Fatalf("receipt after the observation must not be revised: %+v", got)
	}
	table.rows[key(b.TimeUTC, b.Symbol, b.Venue)] = storedRow{retrieved: observed.Add(-time.Minute), batch: "x"}
	got, _ = w.WriteRead(context.Background(), Read{ObservedBefore: observed, Bars: []marketminute.Bar{b}}, "b")
	if got.RevisionsOffered != 0 {
		t.Fatalf("a read without Revise (websocket) offered a revision: %+v", got)
	}
	got, _ = w.WriteRead(context.Background(), Read{ObservedBefore: observed, Bars: []marketminute.Bar{b}, Revise: true}, "b")
	if got.RevisionsInserted != 1 {
		t.Fatalf("first revision: %+v", got)
	}
	got, _ = w.WriteRead(context.Background(), Read{ObservedBefore: observed, Bars: []marketminute.Bar{b}, Revise: true}, "b")
	if got.RevisionsInserted != 0 || got.RevisionsOffered != 1 {
		t.Fatalf("second revision must hit ON CONFLICT: %+v", got)
	}
}

func TestFailureRollsBackTheWholeRead(t *testing.T) {
	table := newFakeTable()
	table.failOn = "kr_auction_minute_revisions"
	b := bar(t, VenueKRX, "2026-11-30 15:30:00", marketminute.SegmentUnknown, "5")
	fresh := bar(t, VenueKRX, "2026-11-30 15:31:00", marketminute.SegmentUnknown, "5")
	observed := kstAt(t, "2026-11-30 15:40:00")
	table.rows[key(b.TimeUTC, b.Symbol, b.Venue)] = storedRow{retrieved: observed.Add(-time.Hour), batch: "x"}
	w, _ := NewPGWriter(table, calendar(t), clockAt(observed))
	if _, err := w.WriteRead(context.Background(), Read{ObservedBefore: observed, Bars: []marketminute.Bar{fresh, b}, Revise: true}, "b"); err == nil {
		t.Fatal("want error")
	}
	if table.rollbacks != 1 || table.commits != 0 {
		t.Fatalf("rollbacks %d commits %d", table.rollbacks, table.commits)
	}
	if _, ok := table.rows[key(fresh.TimeUTC, fresh.Symbol, fresh.Venue)]; ok {
		t.Fatal("a bar of the failed read was committed")
	}
}

func TestValidateReadRefusesVenueAndSessionMixing(t *testing.T) {
	good := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	mutate := map[string]func(*marketminute.Bar){
		"NXT label on KRX":      func(b *marketminute.Bar) { b.SessionSegment = marketminute.SegmentNXTOverlap },
		"KRX label on NTX":      func(b *marketminute.Bar) { b.Venue = VenueNTX },
		"US venue":              func(b *marketminute.Bar) { b.Venue = "NASD"; b.SessionSegment = marketminute.SegmentUnknown },
		"source":                func(b *marketminute.Bar) { b.Source = "TOSS" },
		"not a minute":          func(b *marketminute.Bar) { b.TimeUTC = b.TimeUTC.Add(time.Second) },
		"session date not KST":  func(b *marketminute.Bar) { b.SessionDate = b.SessionDate.AddDate(0, 0, -1) },
		"zero price":            func(b *marketminute.Bar) { b.Low = "0" },
		"negative value":        func(b *marketminute.Bar) { b.Value = strp("-1") },
		"bad symbol":            func(b *marketminute.Bar) { b.Symbol = "5930" },
		"unparseable volume":    func(b *marketminute.Bar) { b.Volume = "x" },
		"US label on KRX venue": func(b *marketminute.Bar) { b.SessionSegment = marketminute.SegmentUSRegular },
	}
	for name, change := range mutate {
		t.Run(name, func(t *testing.T) {
			b := good
			change(&b)
			if err := ValidateRead([]marketminute.Bar{b}); !errors.Is(err, ErrRefused) {
				t.Fatalf("want refusal, got %v", err)
			}
		})
	}
	other := good
	other.Venue, other.SessionSegment = VenueNTX, marketminute.SegmentNXTOverlap
	if err := ValidateRead([]marketminute.Bar{good, other}); !errors.Is(err, ErrRefused) {
		t.Fatalf("a read mixing KRX and NTX must be refused, got %v", err)
	}
	if err := ValidateRead([]marketminute.Bar{good}); err != nil {
		t.Fatal(err)
	}
	otherSymbol := good
	otherSymbol.Symbol = "000660"
	if err := ValidateRead([]marketminute.Bar{good, otherSymbol}); !errors.Is(err, ErrRefused) {
		t.Fatalf("a read mixing symbols must be refused, got %v", err)
	}
	table := newFakeTable()
	w, _ := NewPGWriter(table, calendar(t), nil)
	if _, err := w.WriteRead(context.Background(), Read{Bars: []marketminute.Bar{good, other}}, "b"); !errors.Is(err, ErrRefused) || table.began != 0 {
		t.Fatalf("refused read reached the database: %v began=%d", err, table.began)
	}
}

func TestShadowLineIsTheInsertRow(t *testing.T) {
	var out bytes.Buffer
	retrieved := time.Date(2026, 11, 30, 1, 2, 3, 400000000, time.UTC)
	s := NewShadowWriter(&out, clockAt(retrieved))
	b := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	nullValue := b
	nullValue.TimeUTC = nullValue.TimeUTC.Add(time.Minute)
	nullValue.Value = nil
	got, err := s.WriteRead(context.Background(), Read{Bars: []marketminute.Bar{b, nullValue}}, "fillwire-minutes-kr-z")
	if err != nil || got.WouldWrite != 2 {
		t.Fatalf("%+v %v", got, err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	want := `{"time_utc":"2026-11-30T01:00:00Z","session_date_kst":"2026-11-30","symbol":"005930","venue":"KRX","session_segment":"KRX_REGULAR","source":"KIS","open":"100","high":"101","low":"99","close":"100.5","volume":"1","value":"1000","retrieved_at":"2026-11-30T01:02:03.4Z","batch_id":"fillwire-minutes-kr-z"}
{"time_utc":"2026-11-30T01:01:00Z","session_date_kst":"2026-11-30","symbol":"005930","venue":"KRX","session_segment":"KRX_REGULAR","source":"KIS","open":"100","high":"101","low":"99","close":"100.5","volume":"1","value":null,"retrieved_at":"2026-11-30T01:02:03.4Z","batch_id":"fillwire-minutes-kr-z"}
`
	if out.String() != want {
		t.Fatalf("shadow lines\n got %s\nwant %s", out.String(), want)
	}
}

func TestBatchIDShape(t *testing.T) {
	id := NewBatchID(BatchPrefixREST, time.Date(2026, 11, 30, 4, 15, 0, 0, time.UTC))
	if !strings.HasPrefix(id, "fillwire-minutes-kr-20261130T041500Z-") || len(id) != len("fillwire-minutes-kr-20261130T041500Z-")+8 {
		t.Fatalf("batch id %q", id)
	}
	for _, prefix := range []string{BatchPrefixREST, BatchPrefixWS} {
		lower := strings.ToLower(NewBatchID(prefix, time.Now()))
		if strings.Contains(lower, "backfill") || strings.HasPrefix(lower, "promote-") || strings.HasPrefix(lower, "session-minutes") {
			t.Fatalf("batch prefix %q collides with an excluded or Python prefix", prefix)
		}
	}
}

func TestParseModeDefaultsOff(t *testing.T) {
	for raw, want := range map[string]Mode{"": ModeOff, "off": ModeOff, "dry": ModeDry, "shadow": ModeShadow, "write": ModeWrite} {
		if got, err := ParseMode(raw); err != nil || got != want {
			t.Fatalf("ParseMode(%q) = %v, %v", raw, got, err)
		}
	}
	if _, err := ParseMode("WRITE"); err == nil {
		t.Fatal("unknown mode accepted")
	}
}

// The Python candidate test also checks the venue itself, not only the read.
func TestRevisionCandidateIsKRXOnly(t *testing.T) {
	window := AuctionWindow{From: 15*60 + 19, To: 15*60 + 30}
	observed := kstAt(t, "2026-11-30 15:40:00")
	krx := bar(t, VenueKRX, "2026-11-30 15:30:00", marketminute.SegmentUnknown, "5")
	if !revisionCandidate(krx, observed, window) {
		t.Fatal("KRX auction bar must be a candidate")
	}
	ntx := krx
	ntx.Venue = VenueNTX
	if revisionCandidate(ntx, observed, window) {
		t.Fatal("NTX bar must never be a candidate")
	}
	otherDay := krx
	otherDay.SessionDate = otherDay.SessionDate.AddDate(0, 0, -1)
	if revisionCandidate(otherDay, observed, window) {
		t.Fatal("a bar of another session date must not be a candidate")
	}
}

// fakeRoleConn models a login that is a member of some roles: SET ROLE to a
// member role changes current_user, anything else is refused.
type fakeRoleConn struct {
	login   string
	member  map[string]bool
	current string
	execs   []string
}

func (c *fakeRoleConn) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	c.execs = append(c.execs, sql)
	role := strings.Trim(strings.TrimPrefix(sql, "SET ROLE "), `"`)
	if !c.member[role] {
		return pgconn.CommandTag{}, errors.New("permission denied to set role")
	}
	c.current = role
	return pgconn.NewCommandTag("SET"), nil
}

func (c *fakeRoleConn) QueryRow(context.Context, string, ...any) pgx.Row {
	current := c.current
	if current == "" {
		current = c.login
	}
	return fakeRow{current}
}

type fakeRow struct{ value string }

func (r fakeRow) Scan(dest ...any) error {
	*(dest[0].(*string)) = r.value
	return nil
}

// The hk 7488 contract: a dedicated login inheriting the NOLOGIN group.
// current_user is the login until SET ROLE; the writer must accept it.
func TestAssumeRoleForAGroupMemberLogin(t *testing.T) {
	conn := &fakeRoleConn{login: "fillwire_marketdata", member: map[string]bool{DefaultRole: true}}
	if err := assumeRole(context.Background(), conn, DefaultRole); err != nil {
		t.Fatalf("member login refused: %v", err)
	}
	if len(conn.execs) != 1 || conn.execs[0] != `SET ROLE "at_marketdata_writer"` {
		t.Fatalf("statements %q", conn.execs)
	}
	outsider := &fakeRoleConn{login: "at_app", member: map[string]bool{}}
	if err := assumeRole(context.Background(), outsider, DefaultRole); !errors.Is(err, ErrRole) {
		t.Fatalf("non-member login must be refused with ErrRole, got %v", err)
	}
	quoted := &fakeRoleConn{login: "x", member: map[string]bool{}}
	_ = assumeRole(context.Background(), quoted, `a"; DROP TABLE t; --`)
	if quoted.execs[0] != `SET ROLE "a""; DROP TABLE t; --"` {
		t.Fatalf("role is not quoted as an identifier: %q", quoted.execs[0])
	}
}

// stuckDB models a connection that stops answering: every statement blocks
// until its context ends. Rollback records the context it was given.
type stuckDB struct {
	mu              sync.Mutex
	rollbackHasTime bool
	rolledBack      bool
}

func (d *stuckDB) Begin(context.Context) (Tx, error) { return &stuckTx{db: d}, nil }

type stuckTx struct{ db *stuckDB }

func (t *stuckTx) Exec(ctx context.Context, _ string, _ ...any) (int64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}
func (t *stuckTx) Commit(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
func (t *stuckTx) Rollback(ctx context.Context) error {
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	deadline, ok := ctx.Deadline()
	t.db.rolledBack = true
	t.db.rollbackHasTime = ok && ctx.Err() == nil && time.Until(deadline) > 0
	return nil
}

// A stalled connection must not hold the caller: the read fails at the
// client-side deadline and the rollback gets a fresh, bounded deadline.
func TestStalledConnectionIsBoundedByAClientDeadline(t *testing.T) {
	db := &stuckDB{}
	w, _ := NewPGWriter(db, calendar(t), nil)
	w.timeout = 50 * time.Millisecond
	done := make(chan error, 1)
	b := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	go func() {
		// The caller's own context never ends, like the poller's.
		_, err := w.WriteRead(context.Background(), Read{Bars: []marketminute.Bar{b}}, "b")
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err %v, want a deadline error", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WriteRead blocked on a stalled connection")
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if !db.rolledBack || !db.rollbackHasTime {
		t.Fatalf("rollback %v with live bounded deadline %v", db.rolledBack, db.rollbackHasTime)
	}
}

func TestRecoveryFinalizesOnlyProvisionalPageEdgeTurnover(t *testing.T) {
	ctx := context.Background()
	first := kstAt(t, "2026-12-16 10:00:00")
	db := newFakeTable()
	writer, err := NewPGWriter(db, calendar(t), clockAt(first.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	edge := bar(t, VenueKRX, "2026-12-16 09:58:00", marketminute.SegmentKRXRegular, "10")
	edge.Value = nil
	edge.ReceivedAt = first
	if _, err := writer.WriteRead(ctx, Read{Backfill: true, Bars: []marketminute.Bar{edge}}, "backfill-seed-first-live"); err != nil {
		t.Fatal(err)
	}
	recovered := edge
	recovered.Value, recovered.ReceivedAt = strp("50"), first.Add(5*time.Minute)
	if _, err := writer.WriteRead(ctx, Read{Backfill: true, Bars: []marketminute.Bar{recovered}}, "backfill-recovered"); err != nil {
		t.Fatal(err)
	}
	rowKey := key(edge.TimeUTC, edge.Symbol, edge.Venue)
	got := db.rows[rowKey]
	if got.args[11] != "50" || got.batch != "first-live" || !got.retrieved.Equal(first) {
		t.Fatalf("recovery must fill the missing value with the original receipt: %+v", got)
	}
	recovered.Value = strp("999")
	if _, err := writer.WriteRead(ctx, Read{Backfill: true, Bars: []marketminute.Bar{recovered}}, "backfill-retry"); err != nil {
		t.Fatal(err)
	}
	if got := db.rows[rowKey]; got.args[11] != "50" || !got.retrieved.Equal(first) {
		t.Fatalf("repeat recovery replaced proven evidence: %+v", got)
	}
}

func TestPromotedKRXKeepsFirstPreFloorAuctionReceipt(t *testing.T) {
	ctx := context.Background()
	now := kstAt(t, "2026-12-16 09:03:00")
	cal := calendar(t)
	db := newFakeTable()
	writer, err := NewPGWriter(db, cal, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	sink := NewPollerSinkWithCalendar(writer, cal)
	var open atomic.Int64
	open.Store(100)
	kis := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"rt_cd":"0","output2":[
			{"stck_bsop_date":"20261216","stck_cntg_hour":"085900","stck_oprc":%q,"stck_hgpr":"109","stck_lwpr":"99","stck_prpr":"100","cntg_vol":"10","acml_tr_pbmn":"1000"},
			{"stck_bsop_date":"20261216","stck_cntg_hour":"090000","stck_oprc":"100","stck_hgpr":"109","stck_lwpr":"99","stck_prpr":"100","cntg_vol":"10","acml_tr_pbmn":"2000"}
		 ]}`, fmt.Sprint(open.Load()))
	}))
	defer kis.Close()
	reader := &marketminute.Client{Host: kis.URL, AppKey: "fixture", AppSecret: "fixture",
		Token: func(context.Context) (string, error) { return "fixture", nil }}
	endpoint, err := marketminute.Endpoint(VenueKRX)
	if err != nil {
		t.Fatal(err)
	}
	limit := ratebudget.Limit{Rate: 100, Burst: 10}
	limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{
		{Name: "kis", AccountRef: "test", Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: endpoint, Limit: limit}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	poller, err := marketminute.NewPoller(marketminute.Config{
		Reader: reader, Reads: sink, Calendar: cal, Limiter: limiter, Provider: "kis", AccountRef: "test",
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	if err := poller.SetTargetPlan([]marketminute.Target{target}, nil, []string{target.Symbol}); err != nil {
		t.Fatal(err)
	}
	initial := now
	batch := sink.StartBatch(now)
	if report, err := poller.Run(ctx); err != nil || report.BackfillCompleted != 1 {
		t.Fatalf("first poll: %+v, %v", report, err)
	}
	open.Store(104)
	now = kstAt(t, "2026-12-16 09:06:00")
	sink.StartBatch(now)
	if _, err := poller.Run(ctx); err != nil {
		t.Fatal(err)
	}
	rowKey := key(kstAt(t, "2026-12-16 08:59:00"), target.Symbol, target.Venue)
	row := db.rows[rowKey]
	if row.batch != batch || !row.retrieved.Equal(initial) || row.args[6] != "100" {
		t.Fatalf("08:59 first receipt must stay live and unchanged: %+v", row)
	}
	if revised := db.revisions[rowKey]; len(revised) == 0 || revised[3] != "104" {
		t.Fatalf("in-window correction must be a revision: %v", revised)
	}
}
