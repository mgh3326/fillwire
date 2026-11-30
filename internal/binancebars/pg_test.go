package binancebars

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"
)

type call struct {
	sql  string
	args []any
}

// fakeDB records statements and answers them from rows (one []any per row).
type fakeDB struct {
	calls  []call
	answer func(sql string, args []any) ([][]any, error)
}

func (f *fakeDB) Query(_ context.Context, sql string, args []any, row func(func(...any) error) error) error {
	f.calls = append(f.calls, call{sql, args})
	if f.answer == nil {
		return nil
	}
	rows, err := f.answer(sql, args)
	if err != nil {
		return err
	}
	for _, values := range rows {
		err := row(func(dest ...any) error {
			if len(dest) != len(values) {
				return fmt.Errorf("scan %d into %d", len(values), len(dest))
			}
			for i, v := range values {
				switch d := dest[i].(type) {
				case *bool:
					*d = v.(bool)
				case *int64:
					*d = v.(int64)
				case *string:
					*d = v.(string)
				case *time.Time:
					*d = v.(time.Time)
				case **time.Time:
					if v != nil {
						tv := v.(time.Time)
						*d = &tv
					}
				default:
					return fmt.Errorf("unsupported dest %T", d)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Every statement the package can send is a SELECT or an INSERT that does
// nothing on conflict; the writer role has no UPDATE or DELETE.
func TestStatementsAreSelectOrInsertDoNothing(t *testing.T) {
	statements := []string{sqlRoleCheck, sqlInstruments, sqlStoredMinutes, sqlWatchlist, sqlRefRows, insertSQL(1), insertSQL(3)}
	mutation := regexp.MustCompile(`(?i)\b(UPDATE|DELETE|TRUNCATE|DROP|ALTER|CREATE|GRANT|MERGE)\s+(SET|FROM|TABLE|INTO|public\.)|DO\s+UPDATE`)
	for _, s := range statements {
		head := strings.ToUpper(strings.Fields(s)[0])
		if head != "SELECT" && head != "INSERT" {
			t.Errorf("statement starts with %s: %s", head, s)
		}
		if mutation.MatchString(s) {
			t.Errorf("statement can mutate rows: %s", s)
		}
	}
	insert := insertSQL(2)
	if !strings.HasSuffix(insert, "ON CONFLICT (instrument_id, time) DO NOTHING RETURNING time") ||
		strings.Count(insert, "TRUE") != 2 || strings.Contains(insert, "ingested_at") || strings.Contains(insert, "$23") {
		t.Fatalf("insert shape: %s", insert)
	}
}

func recordedBars(t *testing.T) (spot, usdm []Bar) {
	spot, _ = closedFrames(t, Spot, "ws_spot_kline.jsonl")
	usdm, _ = closedFrames(t, USDM, "ws_usdm_kline.jsonl")
	return spot, usdm
}

func TestPGSinkKeepsVenuesOnTheirOwnInstruments(t *testing.T) {
	spot, usdm := recordedBars(t)
	db := &fakeDB{answer: func(string, []any) ([][]any, error) {
		return [][]any{{nil}, {nil}, {nil}}, nil // three rows inserted
	}}
	sink := NewPGSink(db, map[Venue]map[string]int64{
		Spot: {"BTCUSDT": 11},
		USDM: {"BTCUSDT": 22, "ETHUSDT": 23},
	})
	n, err := sink.Write(t.Context(), append(spot, usdm...))
	if err != nil || n != 3 {
		t.Fatalf("written %d %v", n, err)
	}
	if sink.Skipped() != 1 {
		t.Fatalf("spot ETHUSDT has no instrument and must be skipped, skipped=%d", sink.Skipped())
	}
	if len(db.calls) != 1 || len(db.calls[0].args) != 33 {
		t.Fatalf("calls %+v", db.calls)
	}
	args := db.calls[0].args
	if args[0] != int64(11) || args[11] != int64(22) || args[22] != int64(23) {
		t.Fatalf("instrument ids %v %v %v", args[0], args[11], args[22])
	}
	btc := spot[0]
	want := []any{int64(11), btc.OpenTime, btc.Open, btc.High, btc.Low, btc.Close, btc.BaseVolume, btc.QuoteVolume, btc.TradeCount, "binance_sdk_ws", btc.CloseTime}
	for i, w := range want {
		if args[i] != w {
			t.Fatalf("arg %d = %v, want %v", i, args[i], w)
		}
	}
	if args[20] != "binance_usdm_ws" {
		t.Fatalf("futures source %v", args[20])
	}
}

func TestPGSinkBatchesUnderTheBindCap(t *testing.T) {
	spot, _ := recordedBars(t)
	var bars []Bar
	for i := 0; i < insertBatch+3; i++ {
		b := spot[0]
		b.OpenTime = b.OpenTime.Add(time.Duration(i) * time.Minute)
		b.CloseTime = b.OpenTime.Add(time.Minute - time.Millisecond)
		bars = append(bars, b)
	}
	db := &fakeDB{}
	if _, err := NewPGSink(db, map[Venue]map[string]int64{Spot: {"BTCUSDT": 1}}).Write(t.Context(), bars); err != nil {
		t.Fatal(err)
	}
	if len(db.calls) != 2 || len(db.calls[0].args) != insertBatch*11 || len(db.calls[1].args) != 33 {
		t.Fatalf("batches: %d calls", len(db.calls))
	}
	db.answer = func(string, []any) ([][]any, error) { return nil, errors.New("boom") }
	if _, err := NewPGSink(db, map[Venue]map[string]int64{Spot: {"BTCUSDT": 1}}).Write(t.Context(), bars[:1]); err == nil {
		t.Fatal("insert error swallowed")
	}
}

func TestCheckWriterRole(t *testing.T) {
	// Column-level UPDATE and TRUNCATE must count as mutation rights.
	for _, want := range []string{"has_any_column_privilege('public.crypto_candles_1m', 'UPDATE')", "'DELETE'", "'TRUNCATE'"} {
		if !strings.Contains(sqlRoleCheck, want) {
			t.Errorf("role check does not ask %s", want)
		}
	}
	for _, tc := range []struct {
		member, insert, mutate bool
		ok                     bool
	}{
		{true, true, false, true},
		{false, true, false, false},
		{true, false, false, false},
		{true, true, true, false},
	} {
		db := &fakeDB{answer: func(string, []any) ([][]any, error) {
			return [][]any{{tc.member, tc.insert, tc.mutate}}, nil
		}}
		err := CheckWriterRole(t.Context(), db)
		if (err == nil) != tc.ok {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

func TestInstrumentsAndStoredMinutes(t *testing.T) {
	kst := time.FixedZone("KST", 9*3600)
	db := &fakeDB{answer: func(sql string, args []any) ([][]any, error) {
		if sql == sqlInstruments {
			if args[0] != "usdm_futures" {
				return nil, fmt.Errorf("product %v", args[0])
			}
			return [][]any{{int64(7), "BTCUSDT"}}, nil
		}
		return [][]any{{time.Date(2026, 11, 30, 13, 0, 0, 0, kst)}, {time.Date(2026, 11, 30, 13, 2, 0, 0, kst)}}, nil
	}}
	ids, missing, err := Instruments(t.Context(), db, USDM, []string{"BTCUSDT", "ETHUSDT"})
	if err != nil || ids["BTCUSDT"] != 7 || len(missing) != 1 || missing[0] != "ETHUSDT" {
		t.Fatalf("ids %v missing %v err %v", ids, missing, err)
	}
	from := time.Date(2026, 11, 30, 4, 0, 0, 0, time.UTC)
	got, err := StoredMinutes(t.Context(), db, 7, from, from.Add(time.Hour))
	if err != nil || len(got) != 2 || got[0].Location() != time.UTC || got[1].Minute() != 2 {
		t.Fatalf("stored %v %v", got, err)
	}
	last := db.calls[len(db.calls)-1]
	if last.sql != sqlStoredMinutes || last.args[0] != int64(7) || last.args[1] != from {
		t.Fatalf("query %+v", last)
	}
}
