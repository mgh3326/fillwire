package binancefills

import (
	"bytes"
	"net/http"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/testutil"
)

func TestBinanceOrderRefresh(t *testing.T) {
	for _, tc := range []struct {
		product product
		mode    string
		market  string
		ref     string
	}{
		{spot, "binance_spot", "crypto", "4293153:TRADE"},
		{usdm, "binance_usdm", "crypto_futures", "8886774:FILLED"},
	} {
		t.Run(string(tc.product), func(t *testing.T) {
			sender, requests := testutil.HoldingsAT(t, http.StatusNoContent, nil)
			trade := fixture(t, string(tc.product)+"-trade")
			canceled := bytes.Replace(trade, []byte(`"x":"TRADE"`), []byte(`"x":"CANCELED"`), 1)
			canceled = bytes.ReplaceAll(canceled, []byte(`"X":"PARTIALLY_FILLED"`), []byte(`"X":"CANCELED"`))
			canceled = bytes.ReplaceAll(canceled, []byte(`"X":"FILLED"`), []byte(`"X":"CANCELED"`))
			var events []string
			for i, raw := range [][]byte{fixture(t, string(tc.product)+"-new"), trade, canceled} {
				f, err := parseOrderFrame(tc.product, raw, "fixture-account", time.Now(), func(mode, market, id, event string) {
					events = append(events, event)
					sender.Order(t.Context(), mode, market, id, event)
				})
				if err != nil || (f != nil) != (i == 1) {
					t.Fatalf("frame %d: fill=%+v error=%v", i, f, err)
				}
			}
			if len(events) != 2 || events[1] != "CANCELED" {
				t.Fatalf("observed events: %v", events)
			}
			got := testutil.ReceiveHolding(t, requests)
			if got != (sink.HoldingsRefresh{AccountMode: tc.mode, Market: tc.market, Reason: "order_event", EventRef: tc.ref}) {
				t.Fatalf("Binance refresh: %+v", got)
			}
			testutil.NoMoreHoldings(t, requests)
		})
	}
}
