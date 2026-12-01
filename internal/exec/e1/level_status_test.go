package e1_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/exec/e1"
)

func TestLevelStatusUsesBrokerEvidenceForPartialCancel(t *testing.T) {
	in := fixtureIntent(t)
	var phase atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		terminal, reason := "null", "broker_terminal_unproven"
		final := ""
		if phase.Load() > 0 {
			terminal, reason = `"cancelled"`, "filled"
		}
		if phase.Load() == 2 {
			final = `,"broker_final_filled_qty":3`
		}
		if phase.Load() == 3 {
			final = `,"broker_final_filled_qty":2`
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
		      "ledger_fill_qty":"2","confirmed_cancel_no_fill":false,"reason":%q%s}}]}}
		`, in.IntentID, terminal, reason, final)
	}))
	defer srv.Close()
	client, err := e1.New(e1.Config{Account: e1.MockAccount, SendEnabled: true, URL: srv.URL + "/execution-intents/children"}, in,
		e1.Options{Token: func() (string, error) { return "fixture", nil }})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []bool{false, false, false, true} {
		phase.Store(int32(i))
		view, settled, err := client.LevelStatus(context.Background(), "level:fixture:0:1", 0)
		if err != nil || settled != want || view.FilledQty != 2 || view.Order != nil {
			t.Fatalf("view=%+v settled=%v err=%v, want settled=%v", view, settled, err, want)
		}
	}
}

func TestLevelChildRecoveryRequiresExactTerms(t *testing.T) {
	in := fixtureIntent(t)
	var delta atomic.Int64
	child := exec.Child{IntentID: in.IntentID, Key: "level:fixture:0:1", Action: exec.ActSubmit, Qty: 2, Price: 70300}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/execution-intents/children/"+child.Key {
			t.Errorf("unexpected child lookup %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, `{"intent_id":%q,"idempotency_key":%q,"action":"submit","target_idempotency_key":null,"quantity":%d,"limit_price_krw":70300,"state":"accepted","broker_order_id":"88","child_id":12,"result":{},"refusal_reason":null}`, in.IntentID, child.Key, 2+delta.Load())
	}))
	defer srv.Close()
	client, err := e1.New(e1.Config{Account: e1.MockAccount, SendEnabled: true, URL: srv.URL + "/execution-intents/children"}, in, e1.Options{Token: func() (string, error) { return "fixture", nil }})
	if err != nil {
		t.Fatal(err)
	}
	out, err := client.LevelChild(context.Background(), child)
	if err != nil || out.Status != exec.StatusAccepted {
		t.Fatalf("%+v %v", out, err)
	}
	delta.Store(1)
	if _, err := client.LevelChild(context.Background(), child); err == nil {
		t.Fatal("accepted different quantity")
	}
}

func TestLevelChildUnknownKeyIsExplicit(t *testing.T) {
	in := fixtureIntent(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) }))
	defer srv.Close()
	client, err := e1.New(e1.Config{Account: e1.MockAccount, SendEnabled: true, URL: srv.URL + "/execution-intents/children"}, in, e1.Options{Token: func() (string, error) { return "fixture", nil }})
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Child{IntentID: in.IntentID, Key: "level:fixture:0:1", Action: exec.ActSubmit, Qty: 2, Price: 70300}
	if _, err := client.LevelChild(context.Background(), child); !errors.Is(err, e1.ErrNotFound) {
		t.Fatalf("404 = %v, want ErrNotFound", err)
	}
}
