package main

import (
	"io"
	"strings"
	"testing"
	"time"
)

// The documented gap finder and fill commands reach the public-table backfill,
// which needs its own DSN, not the research one.
func TestGapsAndFillNeedTheMarketDataDSN(t *testing.T) {
	t.Setenv("UPBIT_MINUTE_WRITER_DSN", "")
	t.Setenv("RESEARCH_PG_DSN", "postgres://unused@127.0.0.1:35432/research")
	for _, args := range [][]string{
		{"gaps", "--symbols", "KRW-BTC,KRW-ETH,KRW-XRP", "--from", "2026-03-27", "--to", "2026-04-14"},
		{"fill", "--symbols", "KRW-XRP", "--from", "2026-03-27", "--to", "2026-04-14", "--batch-id", "upbit_rest_backfill_1m-hk9366"},
	} {
		err := run(t.Context(), args, io.Discard, io.Discard, time.Now)
		if err == nil || !strings.Contains(err.Error(), "UPBIT_MINUTE_WRITER_DSN is required") {
			t.Fatalf("%v: %v", args, err)
		}
	}
}
