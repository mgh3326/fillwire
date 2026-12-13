package chartstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

var (
	// Friday 2026-12-11 09:30 ET, and the writer clock a minute past 09:40.
	usT0  = time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC)
	usNow = time.Date(2026, 12, 11, 14, 45, 0, 0, time.UTC)

	nasdMinutes = chartapi.Series{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m}
	dayMinutes  = chartapi.Series{Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1m}
	nasdDays    = chartapi.Series{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1d}
)

func usCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{"us_day_market":[{"start":"2026-12-11T01:00:00Z","end":"2026-12-11T09:00:00Z"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

func usBar(at time.Time, source string, receipt time.Time) chartapi.Bar {
	bar := chartapi.Bar{Time: at, Open: "212.40", High: "212.50", Low: "212.35", Close: "212.42", Volume: "1000", Source: source, Closed: true, FirstReceivedAt: receipt}
	if source == "KIS" {
		bar.Value = "212420.0"
	}
	return bar
}

func usWriter(t *testing.T, db *fakeDB) DBWriter {
	t.Helper()
	return DBWriter{PG: NewPG(db, nil), USCalendar: usCalendar(t), Now: func() time.Time { return usNow }}
}

// acceptInserts answers an insert with the minutes it was given.
func acceptInserts(db *fakeDB, fragment string) {
	db.on(fragment, func(args []any, _ int) ([][]any, error) {
		var rows [][]any
		switch first := args[0].(type) {
		case []time.Time: // minute insert: parallel arrays
			for _, at := range first {
				rows = append(rows, []any{at})
			}
		case time.Time: // daily insert: one VALUES tuple per bar, ten arguments each
			for i := 0; i < len(args); i += 10 {
				rows = append(rows, []any{args[i].(time.Time)})
			}
		}
		return rows, nil
	})
}

func lastCall(t *testing.T, db *fakeDB, fragment string) call {
	t.Helper()
	for i := len(db.calls) - 1; i >= 0; i-- {
		if strings.Contains(db.calls[i].sql, fragment) {
			return db.calls[i]
		}
	}
	t.Fatalf("no statement with %q", fragment)
	return call{}
}

func TestReadUSMinuteBarsMapsTheVenueAndReportsGenuineReceiptsOnly(t *testing.T) {
	db := &fakeDB{t: t}
	received := usT0.Add(71 * time.Second)
	var venues []any
	db.on("FROM public.us_candles_1m", func(args []any, _ int) ([][]any, error) {
		venues = append(venues, args[1])
		return [][]any{
			{usT0, "212.4", "212.5", "212.3", "212.42", "1000", "212420", "KIS", received},
			{usT0.Add(time.Minute), "1", "1", "1", "1", "5", nil, "UNKNOWN", nil},
		}, nil
	})
	pg := NewPG(db, nil)
	got, err := pg.Read(context.Background(), nasdMinutes, chartapi.Range{From: usT0, Until: usT0.Add(2 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bars) != 2 || got.Bars[0].Source != "KIS" || !got.Bars[0].FirstReceivedAt.Equal(received) || !got.Bars[0].Closed {
		t.Fatalf("bars %+v", got.Bars)
	}
	if got.Bars[1].Value != "" || !got.Bars[1].FirstReceivedAt.IsZero() {
		t.Fatalf("legacy row %+v: want no value and no first receipt", got.Bars[1])
	}
	if _, err := pg.Read(context.Background(), dayMinutes, chartapi.Range{From: usT0, Until: usT0.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if venues[0] != "NASD" || venues[1] != "KIS_DAY" {
		t.Fatalf("stored venues %v, want NASD then KIS_DAY", venues)
	}
	sql := db.calls[0].sql
	for _, want := range []string{"batch_id NOT ILIKE '%backfill%'", "batch_id NOT ILIKE 'promote-%'", "batch_id IS NOT NULL"} {
		if !strings.Contains(sql, want) {
			t.Errorf("read SQL does not withhold unproven receipts (%s):\n%s", want, sql)
		}
	}
}

func TestReadUSDailyBarsAndRefusalOfOtherSeries(t *testing.T) {
	db := &fakeDB{t: t}
	day := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	db.on("FROM public.us_candles_1d", func(args []any, _ int) ([][]any, error) {
		if args[0] != "AAPL" || args[1] != "NASD" {
			t.Errorf("args %v", args)
		}
		return [][]any{{day, "1", "2", "0.5", "1.5", "10", "15", "kis", day.Add(22 * time.Hour)}}, nil
	})
	pg := NewPG(db, nil)
	got, err := pg.Read(context.Background(), nasdDays, chartapi.Range{From: day, Until: day.Add(24 * time.Hour)})
	if err != nil || len(got.Bars) != 1 || got.Bars[0].Value != "15" || got.Bars[0].Source != "kis" {
		t.Fatalf("daily read %+v, %v", got, err)
	}
	for _, s := range []chartapi.Series{
		{Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1d},
		{Market: "us", Venue: "TOSS_INTEGRATED", Symbol: "AAPL", Interval: chartapi.Interval1m},
		{Market: "us", Venue: "KRX", Symbol: "AAPL", Interval: chartapi.Interval1m},
	} {
		if _, err := pg.Read(context.Background(), s, chartapi.Range{From: day, Until: day.Add(time.Hour)}); err == nil {
			t.Errorf("read of %s was served", s.Key())
		}
	}
}

func TestWriteUSMinuteWithPageReceiptIsAFirstReceiptDoNothingInsert(t *testing.T) {
	db := &fakeDB{t: t}
	acceptInserts(db, "INSERT INTO public.us_candles_1m")
	w := usWriter(t, db)
	receipt := usT0.Add(75 * time.Second)
	n, err := w.Write(context.Background(), nasdMinutes, []chartapi.Bar{usBar(usT0, "KIS", receipt), usBar(usT0.Add(time.Minute), "KIS", receipt.Add(time.Minute))})
	if err != nil || n != 2 {
		t.Fatalf("inserted %d, %v", n, err)
	}
	c := lastCall(t, db, "INSERT INTO public.us_candles_1m")
	if !strings.Contains(c.sql, "ON CONFLICT (time, symbol, exchange) DO NOTHING") || strings.Contains(c.sql, "DO UPDATE") {
		t.Fatalf("a chart fill must be DO NOTHING:\n%s", c.sql)
	}
	batches := c.args[13].([]string)
	retrieved := c.args[12].([]*time.Time)
	for i := range batches {
		if !strings.HasPrefix(batches[i], ChartBatchPrefix+"-20261211T144500Z-") ||
			strings.Contains(strings.ToLower(batches[i]), "backfill") || strings.HasPrefix(batches[i], "promote-") {
			t.Errorf("batch %q must not look like a backfill or a promotion", batches[i])
		}
		if retrieved[i] == nil {
			t.Fatalf("row %d has no retrieved_at: a page receipt is first-receipt evidence", i)
		}
	}
	if !retrieved[0].Equal(receipt) || batches[0] != batches[1] {
		t.Fatalf("retrieved %v, batches %v: want the page receipt and one batch per run", retrieved[0], batches)
	}
	if c.args[1].([]string)[0] != "2026-12-11" || c.args[3].([]string)[0] != "NASD" || c.args[4].([]string)[0] != "US_REGULAR" || c.args[5].([]string)[0] != "KIS" {
		t.Fatalf("session_date, exchange, segment, source = %v %v %v %v", c.args[1], c.args[3], c.args[4], c.args[5])
	}
	if v := c.args[11].([]*string)[0]; v == nil || *v != "212420.0" {
		t.Fatalf("value = %v", v)
	}
}

func TestWriteUSMinuteWithoutPageReceiptIsALegacyCacheFill(t *testing.T) {
	db := &fakeDB{t: t}
	acceptInserts(db, "INSERT INTO public.us_candles_1m")
	w := usWriter(t, db)
	if _, err := w.Write(context.Background(), nasdMinutes, []chartapi.Bar{usBar(usT0, "TOSS", time.Time{}), usBar(usT0.Add(time.Minute), "KIS", time.Time{})}); err != nil {
		t.Fatal(err)
	}
	c := lastCall(t, db, "INSERT INTO public.us_candles_1m")
	for i, batch := range c.args[13].([]string) {
		if !strings.HasPrefix(batch, LegacyBatchPrefix) {
			t.Errorf("row %d batch %q: a fill without page evidence is a backfill-legacy batch", i, batch)
		}
		if c.args[12].([]*time.Time)[i] != nil {
			t.Errorf("row %d has retrieved_at: the write clock is not receipt evidence", i)
		}
	}
	// Python's legacy_metadata: a TOSS cache fill is UNKNOWN, a KIS one is labelled.
	if seg := c.args[4].([]string); seg[0] != "UNKNOWN" || seg[1] != "US_REGULAR" {
		t.Fatalf("segments %v", seg)
	}
	if v := c.args[11].([]*string); v[0] != nil || v[1] == nil {
		t.Fatalf("values %v: Toss has none, KIS has its per-bar value", v)
	}
}

func TestWriteUSDayMarketMinutesAreStoredAsKISDay(t *testing.T) {
	db := &fakeDB{t: t}
	acceptInserts(db, "INSERT INTO public.us_candles_1m")
	w := usWriter(t, db)
	start := time.Date(2026, 12, 11, 1, 0, 0, 0, time.UTC)
	if _, err := w.Write(context.Background(), dayMinutes, []chartapi.Bar{usBar(start, "KIS", start.Add(80*time.Second))}); err != nil {
		t.Fatal(err)
	}
	c := lastCall(t, db, "INSERT INTO public.us_candles_1m")
	if c.args[3].([]string)[0] != "KIS_DAY" || c.args[4].([]string)[0] != "US_DAY" {
		t.Fatalf("exchange %v segment %v", c.args[3], c.args[4])
	}
	bad := usBar(start, "KIS", start.Add(80*time.Second))
	bad.High, bad.Low = "212.30", "212.40" // high below low: decide_bar refuses it
	if _, err := w.Write(context.Background(), dayMinutes, []chartapi.Bar{bad}); !errors.Is(err, ErrUSBar) {
		t.Fatalf("an inconsistent day-market bar was written: %v", err)
	}
}

func TestWriteUSRefusesAnythingTheContractForbidsAndWritesNothing(t *testing.T) {
	good := usBar(usT0, "KIS", usT0.Add(80*time.Second))
	mutate := func(f func(*chartapi.Bar)) chartapi.Bar { b := good; f(&b); return b }
	cases := map[string]chartapi.Bar{
		"forming: receipt before start+70s": mutate(func(b *chartapi.Bar) { b.FirstReceivedAt = usT0.Add(69 * time.Second) }),
		"forming: no receipt, writer clock before start+70s": mutate(func(b *chartapi.Bar) {
			b.Time, b.FirstReceivedAt = usNow.Add(-30*time.Second).Truncate(time.Minute), time.Time{}
		}),
		"receipt ahead of the writer clock": mutate(func(b *chartapi.Bar) { b.FirstReceivedAt = usNow.Add(6 * time.Second) }),
		"not closed":                        mutate(func(b *chartapi.Bar) { b.Closed = false }),
		"source outside the vocabulary":     mutate(func(b *chartapi.Bar) { b.Source = "KIWOOM" }),
		"yahoo is not a minute source":      mutate(func(b *chartapi.Bar) { b.Source = "YAHOO" }),
		"not a whole minute":                mutate(func(b *chartapi.Bar) { b.Time = usT0.Add(5 * time.Second) }),
		"before 2000":                       mutate(func(b *chartapi.Bar) { b.Time = time.Date(1999, 12, 31, 14, 30, 0, 0, time.UTC) }),
		"price is not decimal text":         mutate(func(b *chartapi.Bar) { b.Close = "NaN" }),
		"KIS without a value":               mutate(func(b *chartapi.Bar) { b.Value = "" }),
	}
	for name, bad := range cases {
		db := &fakeDB{t: t}
		acceptInserts(db, "INSERT INTO public.us_candles_1m")
		w := usWriter(t, db)
		// The bad bar travels with a good one: the whole group is refused.
		if _, err := w.Write(context.Background(), nasdMinutes, []chartapi.Bar{good, bad}); !errors.Is(err, ErrUSBar) {
			t.Errorf("%s: err = %v, want ErrUSBar", name, err)
		}
		if db.count("INSERT") != 0 {
			t.Errorf("%s: an insert was issued for a refused group", name)
		}
	}
	// A venue with no table, and a writer without the calendar.
	db := &fakeDB{t: t}
	w := usWriter(t, db)
	if _, err := w.Write(context.Background(), chartapi.Series{Market: "us", Venue: "TOSS_INTEGRATED", Symbol: "AAPL", Interval: chartapi.Interval1m}, []chartapi.Bar{good}); err == nil {
		t.Error("a TOSS_INTEGRATED series was written")
	}
	w.USCalendar = nil
	if _, err := w.Write(context.Background(), nasdMinutes, []chartapi.Bar{good}); err == nil {
		t.Error("a US minute was written without the calendar")
	}
	if db.count("INSERT") != 0 {
		t.Error("an insert was issued")
	}
}

func TestWriteUSDailyBarsInsertOnceWithStatementTimeReceipts(t *testing.T) {
	db := &fakeDB{t: t}
	acceptInserts(db, "INSERT INTO public.us_candles_1d")
	w := usWriter(t, db)
	day := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	bar := chartapi.Bar{Time: day, Open: "212.4", High: "214.1", Low: "211.9", Close: "213.7", Volume: "1000", Value: "213700", Source: "kis", Closed: true, FirstReceivedAt: usNow}
	if n, err := w.Write(context.Background(), nasdDays, []chartapi.Bar{bar}); err != nil || n != 1 {
		t.Fatalf("inserted %d, %v", n, err)
	}
	c := lastCall(t, db, "INSERT INTO public.us_candles_1d")
	for _, want := range []string{"ON CONFLICT (time, symbol, exchange) DO NOTHING", "statement_timestamp(), statement_timestamp()", "adj_close"} {
		if !strings.Contains(c.sql, want) {
			t.Errorf("daily insert lacks %q:\n%s", want, c.sql)
		}
	}
	if c.args[1] != "AAPL" || c.args[2] != "NASD" {
		t.Fatalf("args %v", c.args)
	}
	for name, bad := range map[string]chartapi.Bar{
		"minute source tag": func() chartapi.Bar { b := bar; b.Source = "KIS"; return b }(),
		"no value":          func() chartapi.Bar { b := bar; b.Value = ""; return b }(),
		"not at midnight":   func() chartapi.Bar { b := bar; b.Time = day.Add(time.Hour); return b }(),
		"not final":         func() chartapi.Bar { b := bar; b.Closed = false; return b }(),
	} {
		if _, err := w.Write(context.Background(), nasdDays, []chartapi.Bar{bad}); !errors.Is(err, ErrUSBar) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if db.count("INSERT INTO public.us_candles_1d") != 1 {
		t.Error("a refused daily bar reached the database")
	}
}
