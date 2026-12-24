package upbitsrc

import "testing"

// Only JSON whitespace may surround the list. \f and \v are not JSON
// whitespace, so bytes.TrimSpace (which strips them) let them read as an empty
// page, and an empty page certifies the range as no-trade.
func TestDecodeTrimsJSONWhitespaceOnly(t *testing.T) {
	f := &fetcher{kind: minuteKind}
	for _, body := range []string{"\f[]", "\v[]", "[]\f"} {
		if bars, err := f.decode("KRW-BTC", []byte(body)); err == nil {
			t.Errorf("decode(%q) = %d bars, nil; want a refusal", body, len(bars))
		}
	}
	bars, err := f.decode("KRW-BTC", []byte(" \t\r\n[] \n"))
	if err != nil || len(bars) != 0 {
		t.Fatalf("decode of a page with JSON whitespace = %v, %v; want an empty page", bars, err)
	}
}
