package stratruncmd

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mgh3326/fillwire/internal/exec/e1"
)

const testLevelIntentID = "12345678-abcd-4321-aaaa-123456789abc"

func TestLevelPlanATIssueAndRead(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case levelPlansPath:
			if r.Method != "GET" || r.URL.RawQuery != "market=kr" || r.Header.Get(levelPlansTokenHeader) != "plans-token" {
				t.Error("wrong plans read request")
			}
			fmt.Fprint(w, `{"success":true,"schema_version":"level-plans/v2","market":"kr","batch_id":1,"plan_count":1,"plans":[{"plan_id":4,"plan_version":2,"batch_id":1,"symbol":"005930","side":"buy","scoring_rank":1,"scoring_board":"buy","scoring_score":"0.9","held":null}]}`)
		case "/execution-intents/level-plans/4/versions/2/intents":
			body, _ := io.ReadAll(r.Body)
			if r.Method != "POST" || r.Header.Get(e1.DefaultTokenHeader) != "gateway-token" ||
				r.Header.Get(e1.ConfirmHeader) != "lp:4:2" || string(body) != "{}" {
				t.Error("wrong issue request")
			}
			const prefix = `{"plan_id":4,"plan_version":2,"market":"kr","symbol":"005930","side":"buy","intents":[`
			call := calls.Add(1)
			if call == 3 {
				fmt.Fprint(w, prefix+`{"leg":null,"status":"refused","reason":"plan_version_stale","detail":{}}]}`)
				return
			}
			status := "issued"
			if call == 2 {
				status = "existing"
			}
			fmt.Fprintf(w, prefix+`{"leg":null,"status":%q,"intent_id":%q,"journal_key":"lps:%s","expires_at":"2026-12-03T06:30:00Z","max_quantity":2,"limit_price_krw":70000,"order_price":null}]}`, status, testLevelIntentID, testLevelIntentID)
		default:
			t.Error("unexpected route")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	t.Setenv("STRATRUN_TEST_PLANS_TOKEN", "plans-token")
	ctx := context.Background()
	data, err := readLevelPlanRows(ctx, options{plansURL: srv.URL + levelPlansPath, registryTokenEnv: "STRATRUN_TEST_PLANS_TOKEN"})
	if err != nil {
		t.Fatal(err)
	}
	rows, _, err := decodeLevelPlanRows(data, levelPlansMarket)
	if err != nil || len(rows) != 1 {
		t.Fatalf("decode plans: %v, %v", rows, err)
	}
	at, err := newLevelPlanAT(srv.URL+levelChildrenPath, "gateway-token")
	if err != nil {
		t.Fatal(err)
	}
	defer at.http.CloseIdleConnections()
	first, err := at.issue(ctx, rows[0], levelIssueBody{})
	if err != nil || first.Status != "issued" {
		t.Fatalf("issue: %+v, %v", first, err)
	}
	again, err := at.issue(ctx, rows[0], levelIssueBody{})
	if err != nil || again.Status != "existing" || first.Key != again.Key || first.Expires != again.Expires {
		t.Fatalf("idempotent issue: %+v, %v", again, err)
	}
	stale, err := at.issue(ctx, rows[0], levelIssueBody{})
	if err != nil || stale.Reason != "plan_version_stale" || stale.ID != "" {
		t.Fatalf("superseded issue: %+v, %v", stale, err)
	}
}
