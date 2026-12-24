package binancesrc

import (
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

// Only JSON whitespace may surround the list. \f and \v are not JSON
// whitespace, so bytes.TrimSpace (which strips them) let them read as an empty
// page, and an empty page certifies the range as no-trade.
func TestDecodeTrimsJSONWhitespaceOnly(t *testing.T) {
	f := &fetcher{kind: minuteKind}
	window := chartapi.Range{From: time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC), Until: time.Date(2026, 12, 12, 0, 30, 0, 0, time.UTC)}
	for _, body := range []string{"\f[]", "\v[]", "[]\f"} {
		if bars, err := f.decode([]byte(body), window, 500, time.Time{}); err == nil {
			t.Errorf("decode(%q) = %d bars, nil; want a refusal", body, len(bars))
		}
	}
	bars, err := f.decode([]byte(" \t\r\n[] \n"), window, 500, time.Time{})
	if err != nil || len(bars) != 0 {
		t.Fatalf("decode of a page with JSON whitespace = %v, %v; want an empty page", bars, err)
	}
}
