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
	krxMinute = chartapi.Series{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m}
	ntxMinute = chartapi.Series{Market: "kr", Venue: "NTX", Symbol: "005930", Interval: chartapi.Interval1m}
	krxDay    = chartapi.Series{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1d}
	// Monday 2026-11-30 09:00 KST.
	kr0900 = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
)

func krCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	c, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func krBar(at time.Time, source string, receivedAfterEnd time.Duration) chartapi.Bar {
	return chartapi.Bar{Time: at, Open: "70000", High: "70100", Low: "69900", Close: "70050", Volume: "12", Value: "840000",
		Source: source, FirstReceivedAt: at.Add(time.Minute + receivedAfterEnd), Closed: true}
}

func krWriter(t *testing.T, db *fakeDB, now time.Time) DBWriter {
	t.Helper()
	return DBWriter{PG: NewPG(db, nil), Calendar: krCalendar(t), Now: func() time.Time { return now }}
}

func insertCapture(t *testing.T, db *fakeDB, table string, calls *[]call) {
	t.Helper()
	db.on("INSERT INTO "+table, func(args []any, _ int) ([][]any, error) {
		var rows [][]any
		per := 14
		if strings.Contains(table, "1d") {
			per = 10
		}
		for i := 0; i < len(args)/per; i++ {
			rows = append(rows, []any{args[i*per]})
		}
		return rows, nil
	})
}

func TestKRMinuteInsertFollowsTheWriterContract(t *testing.T) {
	db := &fakeDB{t: t}
	insertCapture(t, db, "public.kr_candles_1m", nil)
	now := kr0900.Add(20 * time.Minute)
	w := krWriter(t, db, now)
	// 09:00 received 10 s after its end (a first receipt), 09:01 received 8
	// minutes after its end (a historical fill).
	n, err := w.Write(context.Background(), krxMinute, []chartapi.Bar{
		krBar(kr0900, "KIS", 10*time.Second),
		krBar(kr0900.Add(time.Minute), "KIS", 8*time.Minute),
	})
	if err != nil || n != 2 {
		t.Fatalf("write = %d, %v", n, err)
	}
	if len(db.calls) != 2 {
		t.Fatalf("%d statements, want one per batch class", len(db.calls))
	}
	byBatch := map[string][]any{}
	for _, c := range db.calls {
		sql := c.sql
		if !strings.Contains(sql, "ON CONFLICT (time, symbol, venue) DO NOTHING") || strings.Contains(sql, "DO UPDATE") {
			t.Fatalf("a chart cache fill must be INSERT ... DO NOTHING: %s", sql)
		}
		if strings.Contains(sql, "UPDATE") || strings.Contains(sql, "DELETE") {
			t.Fatalf("writer role has no UPDATE/DELETE of values: %s", sql)
		}
		byBatch[c.args[13].(string)] = c.args
	}
	var live, back []any
	for batch, args := range byBatch {
		switch {
		case strings.Contains(batch, "backfill"):
			back = args
			if !strings.HasPrefix(batch, "fillwire-chart-backfill-kr-") {
				t.Fatalf("backfill batch %q", batch)
			}
		default:
			live = args
			if !strings.HasPrefix(batch, "fillwire-chart-kr-") || strings.HasPrefix(batch, "promote-") {
				t.Fatalf("first-receipt batch %q looks like a backfill or promotion", batch)
			}
		}
	}
	if live == nil || back == nil {
		t.Fatalf("batches %v: want one first-receipt and one backfill batch", byBatch)
	}
	// column order: time, session_date_kst, symbol, venue, segment, source, o,h,l,c,v, value, retrieved_at, batch
	if live[0] != kr0900 || live[1] != "2026-11-30" || live[2] != "005930" || live[3] != "KRX" || live[4] != "KRX_REGULAR" || live[5] != "KIS" {
		t.Fatalf("first-receipt row args %v", live[:6])
	}
	if got := live[12].(time.Time); !got.Equal(kr0900.Add(time.Minute + 10*time.Second)) {
		t.Fatalf("retrieved_at = %v, want the page receipt", got)
	}
	if live[11] != "840000" {
		t.Fatalf("value arg %v", live[11])
	}
}

func TestKRMinuteSourceOutsideTheTableVocabularyIsAnsweredNotStored(t *testing.T) {
	db := &fakeDB{t: t}
	insertCapture(t, db, "public.kr_candles_1m", nil)
	w := krWriter(t, db, kr0900.Add(20*time.Minute))
	n, err := w.Write(context.Background(), krxMinute, []chartapi.Bar{
		krBar(kr0900, "KIWOOM", 15*time.Second),
		krBar(kr0900.Add(time.Minute), "NH", 15*time.Second),
		krBar(kr0900.Add(2*time.Minute), "KB", 15*time.Second),
	})
	if n != 1 || !errors.Is(err, ErrSourceNotStorable) {
		t.Fatalf("write = %d, %v; want the KIWOOM bar stored and NH, KB refused", n, err)
	}
	if len(db.calls) != 1 || len(db.calls[0].args) != 14 {
		t.Fatalf("statements %d; only the storable bar is inserted", len(db.calls))
	}
	if !strings.Contains(err.Error(), "KB,NH") {
		t.Fatalf("error %q should name the sources", err)
	}
}

func TestKRMinuteWriteRefusesWhatTheContractRefuses(t *testing.T) {
	now := kr0900.Add(20 * time.Minute)
	cases := map[string]struct {
		series chartapi.Series
		bar    chartapi.Bar
	}{
		"receipt before the bar is final": {krxMinute, krBar(kr0900, "KIS", -30*time.Second)},
		"receipt ahead of the writer":     {krxMinute, krBar(now, "KIS", 0)},
		"not closed":                      {krxMinute, func() chartapi.Bar { b := krBar(kr0900, "KIS", 10*time.Second); b.Closed = false; return b }()},
		"no receipt":                      {krxMinute, func() chartapi.Bar { b := krBar(kr0900, "KIS", 10*time.Second); b.FirstReceivedAt = time.Time{}; return b }()},
		"not minute aligned":              {krxMinute, krBar(kr0900.Add(time.Second), "KIS", 10*time.Second)},
		"outside the venue's sessions":    {krxMinute, krBar(kr0900.Add(-30*time.Minute), "KIS", 10*time.Second)},
		"nxt gap 08:50":                   {ntxMinute, krBar(kr0900.Add(-10*time.Minute), "KIS", 10*time.Second)},
		"another market":                  {chartapi.Series{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m}, krBar(kr0900, "KIS", 10*time.Second)},
		"another venue":                   {chartapi.Series{Market: "kr", Venue: "NASD", Symbol: "005930", Interval: chartapi.Interval1m}, krBar(kr0900, "KIS", 10*time.Second)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			db := &fakeDB{t: t}
			w := krWriter(t, db, now)
			if n, err := w.Write(context.Background(), c.series, []chartapi.Bar{c.bar}); err == nil || n != 0 || len(db.calls) != 0 {
				t.Fatalf("write = %d, %v with %d statements; want refused before any statement", n, err, len(db.calls))
			}
		})
	}
	if _, err := (DBWriter{PG: NewPG(&fakeDB{t: t}, nil), Now: func() time.Time { return now }}).Write(context.Background(), krxMinute, []chartapi.Bar{krBar(kr0900, "KIS", 10*time.Second)}); err == nil {
		t.Fatal("a KR minute write without the calendar must be refused")
	}
}

func TestKRNXTMinuteIsLabelledWithItsOwnSegment(t *testing.T) {
	db := &fakeDB{t: t}
	insertCapture(t, db, "public.kr_candles_1m", nil)
	w := krWriter(t, db, kr0900.Add(time.Hour))
	pre := kr0900.Add(-time.Hour) // 08:00 KST
	if _, err := w.Write(context.Background(), ntxMinute, []chartapi.Bar{krBar(pre, "KIS", 10*time.Second), krBar(kr0900, "KIS", 10*time.Second)}); err != nil {
		t.Fatal(err)
	}
	args := db.calls[0].args
	if args[3] != "NTX" || args[4] != "NXT_PRE" || args[14+3] != "NTX" || args[14+4] != "NXT_OVERLAP" {
		t.Fatalf("NTX rows carry venue/segment %v %v and %v %v", args[3], args[4], args[17], args[18])
	}
}

func TestKRMinuteReadIsPerVenueAndHidesSyntheticReceipts(t *testing.T) {
	db := &fakeDB{t: t}
	var venues []any
	db.on("FROM public.kr_candles_1m", func(args []any, _ int) ([][]any, error) {
		venues = append(venues, args[3])
		if args[0] != "005930" {
			t.Errorf("symbol %v", args[0])
		}
		return [][]any{
			{kr0900, "1", "2", "0.5", "1.5", "10", "15", "KIS", kr0900.Add(time.Minute), true},
			{kr0900.Add(time.Minute), "1", "1", "1", "1", "0", nil, nil, nil, true},
		}, nil
	})
	pg := NewPG(db, nil)
	for _, s := range []chartapi.Series{krxMinute, ntxMinute} {
		got, err := pg.Read(context.Background(), s, chartapi.Range{From: kr0900, Until: kr0900.Add(time.Hour)})
		if err != nil || len(got.Bars) != 2 {
			t.Fatalf("read %s: %v %v", s.Venue, got, err)
		}
		first, second := got.Bars[0], got.Bars[1]
		if first.Source != "KIS" || first.Value != "15" || first.FirstReceivedAt.IsZero() || !first.Closed {
			t.Fatalf("first bar %+v", first)
		}
		if second.Value != "" || second.Source != "" || !second.FirstReceivedAt.IsZero() {
			t.Fatalf("a legacy row has no value, source or receipt: %+v", second)
		}
	}
	if len(venues) != 2 || venues[0] != "KRX" || venues[1] != "NTX" {
		t.Fatalf("venue args %v: each series reads its own venue", venues)
	}
	sql := db.calls[0].sql
	if !strings.Contains(sql, "NOT ILIKE '%backfill%'") || !strings.Contains(sql, "NOT ILIKE 'promote-%'") {
		t.Fatalf("the read must not pass a backfill or promotion receipt off as a first receipt: %s", sql)
	}
}

func TestKRDayReadAndInsert(t *testing.T) {
	db := &fakeDB{t: t}
	day := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	db.on("FROM public.kr_candles_1d", func(args []any, _ int) ([][]any, error) {
		if args[3] != "KRX" {
			t.Errorf("venue %v", args[3])
		}
		return [][]any{{day, "1", "2", "0.5", "1.5", "10", "15", "kis", day.Add(16 * time.Hour), true}}, nil
	})
	insertCapture(t, db, "public.kr_candles_1d", nil)
	pg := NewPG(db, nil)
	got, err := pg.Read(context.Background(), krxDay, chartapi.Range{From: day, Until: day.Add(24 * time.Hour)})
	if err != nil || len(got.Bars) != 1 || got.Bars[0].Source != "kis" || !got.Bars[0].Closed {
		t.Fatalf("read %+v %v", got, err)
	}
	w := krWriter(t, db, day.Add(48*time.Hour))
	bar := chartapi.Bar{Time: day, Open: "1", High: "2", Low: "1", Close: "2", Volume: "5", Value: "7", Source: "kis", FirstReceivedAt: day.Add(30 * time.Hour), Closed: true}
	n, err := w.Write(context.Background(), krxDay, []chartapi.Bar{bar})
	if err != nil || n != 1 {
		t.Fatalf("write %d %v", n, err)
	}
	var sql string
	for _, c := range db.calls {
		if strings.Contains(c.sql, "INSERT INTO public.kr_candles_1d") {
			sql = c.sql
		}
	}
	if !strings.Contains(sql, "statement_timestamp(), statement_timestamp()") || !strings.Contains(sql, "ON CONFLICT (time, symbol, venue) DO NOTHING") {
		t.Fatalf("daily insert: %s", sql)
	}
	bar.Value = ""
	if _, err := w.Write(context.Background(), krxDay, []chartapi.Bar{bar}); err == nil {
		t.Fatal("kr_candles_1d.value is NOT NULL: a bar without one must be refused")
	}
}
