package marketevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestKSDATFixtureParity(t *testing.T) {
	in, err := os.Open("testdata/ksd_at_parity.json")
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	var fixture struct {
		Cases []struct {
			Kind   string
			Row    map[string]any
			Python map[string]any
		}
	}
	decoder := json.NewDecoder(in)
	decoder.UseNumber()
	if err := decoder.Decode(&fixture); err != nil {
		t.Fatal(err)
	}
	byKind := make(map[string]ksdSpec, len(ksdSpecs))
	for _, spec := range ksdSpecs {
		byKind[spec.kind] = spec
	}
	kinds, events, values := map[string]bool{}, 0, 0
	for i, item := range fixture.Cases {
		t.Run(fmt.Sprintf("%s_%d", item.Kind, i), func(t *testing.T) {
			event, err := normalizeKSD(byKind[item.Kind], item.Row, time.Date(2026, 11, 25, 3, 0, 0, 0, time.UTC))
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			var candidate map[string]any
			decoder := json.NewDecoder(strings.NewReader(string(raw)))
			decoder.UseNumber()
			if err := decoder.Decode(&candidate); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(candidate, item.Python) {
				want, _ := json.Marshal(item.Python)
				t.Fatalf("Go: %s\nAT: %s", raw, want)
			}
			kinds[item.Kind] = true
			events++
			values += len(event.Values)
		})
	}
	if len(kinds) != 12 {
		t.Fatalf("expected all 12 kinds, got %d", len(kinds))
	}
	t.Logf("AT fixture parity: %d kinds, %d events, %d values, 0 differences", len(kinds), events, values)
}

func TestKSDScheduleAndMalformedThreshold(t *testing.T) {
	slot, _ := time.Parse(time.RFC3339, "2026-11-28T06:15:00+09:00")
	received := time.Date(2026, 11, 27, 22, 0, 0, 0, time.UTC)
	good := map[string]any{"sht_cd": "005930", "record_date": "20261124", "per_sto_divi_amt": "1.00"}
	for _, malformed := range []int{5, 6} {
		t.Run(fmt.Sprint(malformed), func(t *testing.T) {
			store := new(fakeStore)
			source := Source{Name: KISKSD, Writer: store, Clock: func() time.Time { return received }}
			source.KSD = func(_ context.Context, kind, from, to string) ([]map[string]any, error) {
				if from != "20261121" || to != "20261128" {
					t.Fatalf("unexpected window %s..%s", from, to)
				}
				switch kind {
				case "dividend":
					rows := []map[string]any{good}
					for i := 0; i < malformed; i++ {
						rows = append(rows, map[string]any{"sht_cd": "005930", "record_date": "2026111"})
					}
					return rows, nil
				case "list_info":
					return []map[string]any{{"list_dt": ""}, {"list_dt": nil}, {}}, nil
				default:
					return nil, nil
				}
			}
			if !source.NextPoll(slot.Add(-time.Nanosecond)).Equal(slot) || !source.NextPoll(slot).Equal(slot.AddDate(0, 0, 1)) {
				t.Fatal("schedule differs from AT DAG")
			}
			capture, err := source.Collect(context.Background(), slot, false)
			if (err != nil) != (malformed > 5) || len(store.saved) != 1 || len(store.saved[0].KSDEvents) != 1 {
				t.Fatalf("error=%v writes=%v", err, store.saved)
			}
			if len(capture.KSDResults) != 12 || capture.KSDResults[0].Malformed != malformed ||
				capture.KSDResults[7].Kind != "list_info" || capture.KSDResults[7].Unscheduled != 3 {
				t.Fatalf("unexpected statistics: %+v", capture.KSDResults)
			}
			if malformed == 5 {
				snapshot, err := candidateSnapshot(capture)
				if err != nil || len(snapshot[eventsTable]) != 1 || len(snapshot[valuesTable]) != 1 || len(snapshot[partitionsTable]) != 0 {
					t.Fatalf("unexpected comparison snapshot: %v, %v", snapshot, err)
				}
			}
		})
	}
}

func TestKSDCappedWindowRefetch(t *testing.T) {
	start, _ := time.Parse(dateLayout, "2026-11-01")
	end := start.AddDate(0, 0, 2)
	var calls []string
	var truncated []KSDWindow
	kept := 0
	fetch := func(_ context.Context, _, from, to string) ([]map[string]any, error) {
		calls = append(calls, from+".."+to)
		switch from + ".." + to {
		case "20261101..20261103", "20261101..20261102", "20261101..20261101":
			return make([]map[string]any, 100), nil
		default:
			return []map[string]any{{}}, nil
		}
	}
	err := visitKSDWindows(context.Background(), fetch, "list_info", start, end, func(rows []map[string]any, window *KSDWindow) {
		kept += len(rows)
		if window != nil {
			truncated = append(truncated, *window)
		}
	})
	want := []string{"20261101..20261103", "20261101..20261102", "20261101..20261101", "20261102..20261102", "20261103..20261103"}
	if err != nil || !slices.Equal(calls, want) || kept != 102 ||
		!slices.Equal(truncated, []KSDWindow{{"2026-11-01", "2026-11-01"}}) {
		t.Fatalf("calls=%v kept=%d truncated=%v err=%v", calls, kept, truncated, err)
	}
}

func TestKSDTransportFailureDoesNotSavePartialRun(t *testing.T) {
	store := new(fakeStore)
	unavailable := errors.New("provider unavailable")
	source := Source{Name: KISKSD, Writer: store, KSD: func(_ context.Context, kind, _, _ string) ([]map[string]any, error) {
		if kind == "dividend" {
			return []map[string]any{{"sht_cd": "005930", "record_date": "20261124"}}, nil
		}
		return nil, unavailable
	}}
	if _, err := source.Collect(context.Background(), time.Now(), false); !errors.Is(err, unavailable) || len(store.saved) != 0 {
		t.Fatalf("err=%v writes=%v", err, store.saved)
	}
}

func TestKSDStartupWriterGate(t *testing.T) {
	ksdUpdateGuard := strings.Replace(dailyGuard(), "'finnhub'", "'finnhub','kis_ksd'", 1)
	// Mirrors public.reject_non_ksd_market_event_value_delete from AT
	// migration 20261222_hk9663_ksd_updates.
	ksdDeleteGuard := `
        DECLARE
            writer_member boolean;
        BEGIN
            SELECT pg_catalog.pg_has_role(current_user, writer.oid, 'member')
                   AND NOT active_role.rolsuper
              INTO writer_member
              FROM pg_catalog.pg_roles AS writer
              JOIN pg_catalog.pg_roles AS active_role
                ON active_role.rolname = current_user
             WHERE writer.rolname = 'at_marketdata_writer';

            IF COALESCE(writer_member, false) THEN
                IF NOT EXISTS (
                    SELECT 1
                      FROM public.market_events AS event
                     WHERE event.id = OLD.event_id AND event.source = 'kis_ksd'
                       FOR SHARE
                ) THEN
                    RAISE EXCEPTION 'at_marketdata_writer may delete only KIS KSD event values';
                END IF;
            END IF;
            RETURN OLD;
        END;
        `
	for _, tc := range []struct {
		name          string
		guard         string
		deleteGrant   bool
		deleteGuard   string
		deleteGuardOn bool
		want          error
	}{
		{"active DART and Finnhub guard", dailyGuard(), true, ksdDeleteGuard, true, errKSDWriterNotReady},
		{"KSD mentioned in comment", dailyGuard() + " -- 'kis_ksd'", true, ksdDeleteGuard, true, errKSDWriterNotReady},
		{"missing active trigger", "", true, ksdDeleteGuard, true, errKSDWriterNotReady},
		{"missing DELETE", ksdUpdateGuard, false, ksdDeleteGuard, true, errKSDWriterNotReady},
		{"missing value-delete guard", ksdUpdateGuard, true, "", true, errKSDWriterNotReady},
		{"disabled value-delete guard", ksdUpdateGuard, true, ksdDeleteGuard, false, errKSDWriterNotReady},
		{"kis_ksd only in a line comment", ksdUpdateGuard, true,
			strings.Replace(ksdDeleteGuard, "event.source = 'kis_ksd'", "event.source = 'dart' -- 'kis_ksd'", 1), true, errKSDWriterNotReady},
		{"kis_ksd only in a block comment", ksdUpdateGuard, true,
			strings.Replace(ksdDeleteGuard, "event.source = 'kis_ksd'", "event.source = 'dart' /* 'kis_ksd' */", 1), true, errKSDWriterNotReady},
		{"active KSD guard and value-delete guard", ksdUpdateGuard, true, ksdDeleteGuard, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var guardSQL string
			query := func(_ context.Context, sql string, _ ...any) pgx.Row {
				return funcRow(func(values ...any) error {
					switch {
					case strings.Contains(sql, "trg_market_event_values_writer_ksd_delete_guard"):
						guardSQL = sql
						if tc.deleteGuard == "" || !tc.deleteGuardOn {
							return pgx.ErrNoRows
						}
						*values[0].(*string) = tc.deleteGuard
					case strings.Contains(sql, "trg_market_events_writer_notice_source_guard"):
						if tc.guard == "" {
							return pgx.ErrNoRows
						}
						*values[0].(*string) = tc.guard
					case strings.Contains(sql, "'DELETE'"):
						*values[0].(*bool) = tc.deleteGrant
					default:
						*values[0].(*bool) = true
					}
					return nil
				})
			}
			if err := checkWriter(context.Background(), query, true); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if guardSQL != "" && !strings.Contains(guardSQL, "tgenabled IN ('O','A')") {
				t.Fatal("value-delete guard query does not require an enabled trigger")
			}
		})
	}
}

type funcRow func(...any) error

func (f funcRow) Scan(values ...any) error { return f(values...) }

func TestKSDMalformedDateAndValueShapes(t *testing.T) {
	for _, tc := range []struct {
		index int
		row   map[string]any
	}{
		{0, map[string]any{"sht_cd": "005930", "record_date": "20261120", "divi_pay_dt": "2026-12-1"}},
		{1, map[string]any{"sht_cd": "005930", "record_date": "20261120", "fix_price": json.Number("1.5")}},
		{1, map[string]any{"sht_cd": "005930", "record_date": "20261120", "fix_price": "NaN"}},
		{10, map[string]any{"sht_cd": "005930", "depo_date": "2027/01/01 ~ 2026/11/27"}},
		{10, map[string]any{"sht_cd": "005930", "depo_date": "2026/11/20~2026/11/25"}},
		{10, map[string]any{"sht_cd": "005930", "depo_date": "2026/11/27 ~ 2027/11/27 "}},
		{11, map[string]any{"sht_cd": "005930", "gen_meet_dt": "2026/11/27 ~ 2027/11/27"}},
	} {
		if _, err := normalizeKSD(ksdSpecs[tc.index], tc.row, time.Time{}); !errors.Is(err, errKSDMalformed) {
			t.Errorf("%s accepted malformed case %+v: %v", ksdSpecs[tc.index].kind, tc.row, err)
		}
	}
}
