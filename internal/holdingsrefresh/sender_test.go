package holdingsrefresh_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/testutil"
)

func TestOrderRefreshSendsLatestSuppressedEventAfterWindow(t *testing.T) {
	// A refresh accepted before a later event cannot observe that event.
	sender, requests := testutil.HoldingsAT(t, http.StatusNoContent, nil)
	start := time.Now()
	sender.Order(t.Context(), "toss_live", "kr", "first", "PARTIAL_FILL")
	if got := testutil.ReceiveHolding(t, requests); got.EventRef != "first:PARTIAL_FILL" {
		t.Fatalf("leading event: %+v", got)
	}
	sender.Order(t.Context(), "toss_live", "kr", "second", "FILL")
	sender.Order(t.Context(), "toss_live", "kr", "latest", "FILL")
	if time.Since(start) >= 2*time.Second {
		t.Fatal("fixture events must arrive inside the first coalescing window")
	}
	got := testutil.ReceiveHolding(t, requests)
	if time.Since(start) < 2*time.Second || got.EventRef != "latest:FILL" || got.AccountMode != "toss_live" || got.Market != "kr" {
		t.Fatalf("trailing event at %v: %+v", time.Since(start), got)
	}
	testutil.NoMoreHoldings(t, requests)
}
