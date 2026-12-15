package krcandles

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// testdata/targets_kr.json is the shape auto_trader build_targets_payload
// returns for market=kr (targets_report + market, generated_at, errors).
func TestDecodeRecordedTargets(t *testing.T) {
	data, err := os.ReadFile("testdata/targets_kr.json")
	if err != nil {
		t.Fatal(err)
	}
	set, err := DecodeTargets(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(set.Symbols, []string{"069500", "229200", "005930", "000660"}) || set.NXTEligible != nil || set.Backfill != nil {
		t.Fatalf("set %+v", set)
	}
}

func TestDecodeOptionalKeys(t *testing.T) {
	set, err := DecodeTargets([]byte(`{"market":"kr","targeted_symbols":["5930"," 000660 ","005930"],"nxt_eligible":[],"backfill":["000660"],"computed_at":"2026-12-15T00:59:30Z","age_seconds":30.5}`))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(set.Symbols, []string{"005930", "000660"}) || set.NXTEligible == nil || len(set.NXTEligible) != 0 || !reflect.DeepEqual(set.Backfill, []string{"000660"}) {
		t.Fatalf("set %+v", set)
	}
	if set.ComputedAt == nil || set.ComputedAt.Format("2006-01-02T15:04:05Z") != "2026-12-15T00:59:30Z" || set.AgeSeconds == nil || *set.AgeSeconds != 30.5 {
		t.Fatalf("snapshot metadata %+v", set)
	}
	padded, err := DecodeTargets([]byte(`{"targeted_symbols":["005930","5930"]}`))
	if err != nil || !reflect.DeepEqual(padded.Symbols, []string{"005930"}) {
		t.Fatalf("a padded duplicate must collapse: %+v %v", padded, err)
	}
	for _, bad := range []string{`{"market":"us","targeted_symbols":[]}`, `{"market":"kr"}`, `{"targeted_symbols":["AAPL.X"]}`, `[`} {
		if _, err := DecodeTargets([]byte(bad)); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}

func TestPlanTargetsKeepsVenuesApart(t *testing.T) {
	got := PlanTargets([]string{"005930", "000660"}, map[string]bool{"005930": true})
	want := []marketminute.Target{
		{Market: "kr", Symbol: "005930", Venue: "KRX"},
		{Market: "kr", Symbol: "005930", Venue: "NTX"},
		{Market: "kr", Symbol: "000660", Venue: "KRX"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plan %+v", got)
	}
}

func TestFetchTargetsSendsTokenAndMarket(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/trading/api/research-minutes/targets" || r.URL.Query().Get("market") != "kr" || r.Header.Get(DefaultTargetsTokenHeader) != "t0k" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		w.Write([]byte(`{"market":"kr","targeted_symbols":["005930"]}`))
	}))
	defer server.Close()
	set, err := FetchTargets(context.Background(), server.Client(), server.URL+"/trading/api/research-minutes/targets", DefaultTargetsTokenHeader, "t0k")
	if err != nil || !reflect.DeepEqual(set.Symbols, []string{"005930"}) {
		t.Fatalf("%+v %v", set, err)
	}
	_, err = FetchTargets(context.Background(), server.Client(), server.URL+"/trading/api/research-minutes/targets", DefaultTargetsTokenHeader, "wrong")
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("want a status error without the body, got %v", err)
	}
}

func TestTargetsURLPolicy(t *testing.T) {
	for raw, ok := range map[string]bool{
		"https://at.example.invalid/trading/api/research-minutes/targets": true,
		"http://127.0.0.1:8000/trading/api/research-minutes/targets":      true,
		"http://at.example.invalid/targets":                               false,
		"https://user:pw@at.example.invalid/targets":                      false,
	} {
		if err := ValidateTargetsURL(raw); (err == nil) != ok {
			t.Fatalf("%s: %v", raw, err)
		}
	}
}
