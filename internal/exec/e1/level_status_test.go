package e1_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mgh3326/fillwire/internal/exec/e1"
)

func TestLevelStatusUsesBrokerEvidenceForPartialCancel(t *testing.T) {
	in := fixtureIntent(t)
	var confirmed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		terminal, reason := "null", "broker_terminal_unproven"
		if confirmed.Load() {
			terminal, reason = `"cancelled"`, "filled"
		}
		if r.Method != http.MethodGet || r.URL.Path != "/execution-intents/intents/"+in.IntentID ||
			r.Header.Get(e1.DefaultTokenHeader) != "fixture" {
			t.Errorf("unexpected status request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, `{
		  "intent_id":%q,"reconciled":true,"view":{"filled_qty":2},"unresolved":[],"children":[],
		  "exposure":{"basis":"journal_high_water","release":"none",
		    "cap":{"max_quantity":4,"max_notional_krw":300000,"max_single_notional_krw":5000000},
		    "counted":{"quantity":4,"notional_krw":281200},"remaining":{"quantity":0,"notional_krw":18800},
		    "orders":[{"root_idempotency_key":"level:fixture:0:1","high_water_quantity":4,
		      "high_water_notional_krw":281200,"cancel_evidence":{"broker_terminal":%s,
		      "ledger_fill_qty":"2","confirmed_cancel_no_fill":false,"reason":%q}}]}}
		`, in.IntentID, terminal, reason)
	}))
	defer srv.Close()
	client, err := e1.New(e1.Config{Account: e1.MockAccount, SendEnabled: true, URL: srv.URL + "/execution-intents/children"}, in,
		e1.Options{Token: func() (string, error) { return "fixture", nil }})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []bool{false, true} {
		confirmed.Store(want)
		view, settled, err := client.LevelStatus(context.Background(), "level:fixture:0:1")
		if err != nil || settled != want || view.FilledQty != 2 || view.Order != nil {
			t.Fatalf("view=%+v settled=%v err=%v, want settled=%v", view, settled, err, want)
		}
	}
}
