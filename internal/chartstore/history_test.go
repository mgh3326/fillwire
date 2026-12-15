package chartstore

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

func TestHistoryQueriesResearchRoutes(t *testing.T) {
	now := time.Date(2025, 12, 3, 12, 0, 0, 0, time.UTC)
	r := chartapi.Range{From: now, Until: now.Add(time.Minute)}
	for _, tc := range []struct {
		name, market, venue, symbol, session, table, predicate string
		args                                                   []any
	}{
		{"Upbit", "crypto", "upbit", "KRW-BTC", "", "crypto", "venue = $4 AND market = $5", []any{"UPBIT", "KRW"}},
		{"Binance", "crypto", "binance", "BTCUSDT", "", "crypto", "venue = $4", []any{"BINANCE_SPOT"}},
		{"KRX", "kr", "KRX", "005930", "", "kr", "venue = $4 AND venue_pure", []any{"KRX"}},
		{"NXT", "kr", "NTX", "005930", "", "kr", "venue = $4 AND venue_pure", []any{"NXT"}},
		{"US regular", "us", "NASD", "AAPL", "", "us", "session_segment = $5", []any{"NASD", "US_REGULAR"}},
		{"US pre", "us", "NYSE", "IBM", "pre", "us", "session_segment = $5", []any{"NYSE", "US_PRE"}},
		{"US post", "us", "AMEX", "XYZ", "post", "us", "session_segment = $5", []any{"AMEX", "US_POST"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &fakeDB{t: t}
			db.on("FROM research."+tc.table+"_minute_bars", func(args []any, _ int) ([][]any, error) {
				want := append([]any{tc.symbol, r.From, r.Until}, tc.args...)
				if !reflect.DeepEqual(args, want) {
					t.Fatalf("args = %v, want %v", args, want)
				}
				return [][]any{{now, "1", "2", "0.5", "1", "22", nil, "stored_vendor", nil, true}}, nil
			})
			h := &History{db: db}
			got, err := h.Read(t.Context(), chartapi.Series{
				Market: tc.market, Venue: tc.venue, Symbol: tc.symbol, Interval: chartapi.Interval1m, Session: tc.session,
			}, r)
			if err != nil || len(got.Bars) != 1 || got.Bars[0].Source != "stored_vendor" || !got.Bars[0].Closed {
				t.Fatalf("got %+v, %v", got, err)
			}
			sql := db.calls[0].sql
			if !strings.HasPrefix(sql, "SELECT ") || !strings.Contains(sql, tc.predicate) || !strings.Contains(sql, "time_utc >= $2 AND time_utc < $3") {
				t.Fatal(sql)
			}
		})
	}
}

func TestHistoryPoolSetsReadOnly(t *testing.T) {
	_, pool, err := OpenHistory(t.Context(), "postgres://unused@127.0.0.1:1/unused?default_transaction_read_only=off")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if got := pool.Config().ConnConfig.RuntimeParams["default_transaction_read_only"]; got != "on" {
		t.Fatalf("transaction read-only = %q", got)
	}
}
