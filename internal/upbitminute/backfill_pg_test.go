package upbitminute

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

// checkBackfillAgainstPostgres runs the gap finder and the fill with the writer
// role on the CI database, over the rows the candle test left: minutes 0–2 of
// KRW-BTC, all stored and covered.
func checkBackfillAgainstPostgres(t *testing.T, admin, writer *sql.DB) {
	t.Helper()
	from := fixtureMinute
	// Minute 3 had no trade.
	server := &candleServer{date: from.Add(24 * time.Hour), rows: map[string][]json.RawMessage{"KRW-BTC": {
		candleRow("KRW-BTC", from.Add(4*time.Minute)), candleRow("KRW-BTC", from.Add(-time.Minute)),
		candleRow("KRW-BTC", from.Add(-2*time.Minute)), candleRow("KRW-BTC", from.Add(-3*time.Minute)),
	}}}
	b := backfiller{db: writer, public: &publicClient{base: restBase, http: &http.Client{Transport: server}}}
	window := minuteWindow{from.Add(-2 * time.Minute), from.Add(5 * time.Minute)}
	list := backfillOptions{markets: []string{"KRW-BTC"}, window: window}
	gaps, err := runBackfill[gapLine](t, b, list)
	if err != nil || len(gaps) != 2 || gaps[0].Minutes != 2 || gaps[1].Minutes != 2 {
		t.Fatalf("CI gaps %+v, error %v", gaps, err)
	}
	lines, err := runBackfill[fillLine](t, b, fillOptions("KRW-BTC", window.from, window.until))
	if err != nil || len(lines) != 1 || lines[0].Inserted != 3 || lines[0].CoverageSpans != 2 {
		t.Fatalf("CI fill %+v, error %v", lines, err)
	}
	if gaps, err = runBackfill[gapLine](t, b, list); err != nil || len(gaps) != 0 {
		t.Fatalf("CI gaps after the fill %+v, error %v", gaps, err)
	}
	var count int
	if err := admin.QueryRowContext(t.Context(), "SELECT count(*) FROM public.crypto_candles_1m WHERE source = $1", testBatch).Scan(&count); err != nil || count != 3 {
		t.Fatalf("CI backfilled rows %d, error %v", count, err)
	}
}
