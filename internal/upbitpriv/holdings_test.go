package upbitpriv

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/testutil"
)

func TestMyOrderRefresh(t *testing.T) {
	sender, requests := testutil.HoldingsAT(t, http.StatusNoContent, nil)
	raw := docTrade(t)
	var events []string
	for _, state := range []string{"wait", "trade", "done", "cancel"} {
		frame := strings.Replace(raw, `"trade"`, `"`+state+`"`, 1)
		record, err := decodeOrderFrame([]byte(frame), time.Now(), func(id, event string) {
			events = append(events, event)
			sender.Order(t.Context(), "upbit", "crypto", id, event)
		})
		if err != nil || (record != nil) != (state == "trade") {
			t.Fatalf("state %s: record=%+v error=%v", state, record, err)
		}
	}
	if got := strings.Join(events, ","); got != "trade,done,cancel" {
		t.Fatalf("observed states: %s", got)
	}
	got := testutil.ReceiveHolding(t, requests)
	if got != (sink.HoldingsRefresh{AccountMode: "upbit", Market: "crypto", Reason: "order_event", EventRef: "ac2dc2a3-fce9-40a2-a4f6-5987c25c438f:trade"}) {
		t.Fatalf("Upbit refresh: %+v", got)
	}
	testutil.NoMoreHoldings(t, requests)
}
