package usminute

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The payload shape is build_targets_payload's (targets_report + market,
// generated_at, errors).
const targetsAnswer = `{"targeted_symbols":["NVDA","brk-b","AAPL","BRK/B"," "],"targets_by_origin":{"fixed_list":2},
"targets_truncated":{},"targets_truncated_total":0,"targets_tiers":[],"targets_cuts":[],
"targets_decisions":{"trading_day":"2026-11-30","dollar_volume_floor":"100000","decisions":[]},
"market":"us","generated_at":"2026-11-30T14:00:00+00:00","errors":[],"computed_at":"2026-11-30T14:00:10Z","age_seconds":12.5}`

func TestFetchUSSymbolsReadsTheTargetsAPI(t *testing.T) {
	var market, token string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		market, token = request.URL.Query().Get("market"), request.Header.Get(DefaultTargetsTokenHeader)
		writer.Write([]byte(targetsAnswer))
	}))
	defer server.Close()
	symbols, err := FetchUSSymbols(context.Background(), server.Client(), server.URL+"/trading/api/research-minutes/targets", DefaultTargetsTokenHeader, "fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	if market != "us" || token != "fixture-token" {
		t.Fatalf("market=%q token=%q", market, token)
	}
	if want := []string{"AAPL", "BRK.B", "NVDA"}; !reflect.DeepEqual(symbols, want) {
		t.Fatalf("symbols %v, want %v", symbols, want)
	}
}

func TestFetchUSTargetsReadsSnapshotMetadata(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Write([]byte(targetsAnswer))
	}))
	defer server.Close()
	set, err := FetchUSTargets(context.Background(), server.Client(), server.URL, DefaultTargetsTokenHeader, "fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(set.Symbols, []string{"AAPL", "BRK.B", "NVDA"}) {
		t.Fatalf("set %+v", set)
	}
	if set.ComputedAt == nil || set.ComputedAt.Format("2006-01-02T15:04:05Z") != "2026-11-30T14:00:10Z" || set.AgeSeconds == nil || *set.AgeSeconds != 12.5 {
		t.Fatalf("snapshot metadata %+v", set)
	}
}

func TestFetchUSSymbolsRefusals(t *testing.T) {
	answers := map[string]func(http.ResponseWriter, *http.Request){
		"status": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusUnauthorized) },
		"market": func(w http.ResponseWriter, _ *http.Request) {
			w.Write([]byte(`{"market":"kr","targeted_symbols":["005930"]}`))
		},
		"shape": func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(`{"targets":[]}`)) },
		"redirect": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://example.invalid/", http.StatusFound)
		},
	}
	for name, handler := range answers {
		server := httptest.NewServer(http.HandlerFunc(handler))
		if _, err := FetchUSSymbols(context.Background(), server.Client(), server.URL, DefaultTargetsTokenHeader, "t"); err == nil {
			t.Errorf("%s: accepted", name)
		}
		server.Close()
	}
	if err := ValidateTargetsURL("http://at.example.invalid/targets"); err == nil {
		t.Fatal("remote cleartext targets URL accepted")
	}
	if err := ValidateTargetsURL("https://user:pw@at.example.invalid/targets"); err == nil {
		t.Fatal("targets URL with credentials accepted")
	}
}

func TestPlanTargetsNeverGuessesAVenue(t *testing.T) {
	venues := StaticVenues{"NVDA": "NASD", "BRK.B": "NYSE"}
	plan, err := PlanTargets(context.Background(), []string{"AAPL", "BRK.B", "NVDA"}, venues)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Targets) != 2 || plan.Targets[0].Venue != "NYSE" || plan.Targets[1].Symbol != "NVDA" || plan.Targets[1].Market != "us" {
		t.Fatalf("targets %+v", plan.Targets)
	}
	if !reflect.DeepEqual(plan.Unresolved, []string{"AAPL"}) {
		t.Fatalf("unresolved %v", plan.Unresolved)
	}
}

func TestLoadStaticVenues(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.json")
	os.WriteFile(good, []byte(`{"brk/b":"NYSE","NVDA":"NASD"}`), 0o600)
	venues, err := LoadStaticVenues(good)
	if err != nil || venues["BRK.B"] != "NYSE" {
		t.Fatalf("venues %v err %v", venues, err)
	}
	for _, body := range []string{`{"NVDA":"BAQ"}`, `{"NVDA":"KIS_DAY"}`, `["NVDA"]`, `{"":"NASD"}`} {
		bad := filepath.Join(dir, "bad.json")
		os.WriteFile(bad, []byte(body), 0o600)
		if _, err := LoadStaticVenues(bad); err == nil {
			t.Errorf("%s accepted", body)
		}
	}
}

func TestLoadStaticVenuesRejectsConflictingNormalizedSymbols(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "venues.json")
	for _, body := range []string{
		`{"BRK/B":"NYSE","BRK-B":"NASD"}`,
		`{"BRK/B":"NYSE","BRK.B":"NYSE"}`,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(body, `"NASD"`) {
			for range 5 {
				venues, err := LoadStaticVenues(path)
				if err == nil || !strings.Contains(err.Error(), "BRK.B") {
					t.Fatalf("conflicting normalized symbol accepted: venues=%v err=%v", venues, err)
				}
			}
		} else {
			venues, err := LoadStaticVenues(path)
			if err != nil || venues["BRK.B"] != "NYSE" {
				t.Fatalf("equal normalized exchanges: venues=%v err=%v", venues, err)
			}
		}
	}
}

func TestUniverseQueryIsActiveOnlyAndReadOnly(t *testing.T) {
	if !strings.Contains(universeSQL, "is_active IS TRUE") || !strings.HasPrefix(universeSQL, "SELECT ") {
		t.Fatalf("universe SQL: %s", universeSQL)
	}
	if !strings.HasPrefix(strings.TrimSpace(selectSQL), "SELECT ") || strings.Contains(strings.ToUpper(selectSQL), "UPDATE") {
		t.Fatalf("compare SQL: %s", selectSQL)
	}
	// It reads the public store's columns and skips rows without a receipt,
	// whose NULL metadata would not scan.
	got := squash(selectSQL)
	for _, want := range []string{
		"SELECT time, session_date::text, symbol, exchange,",
		"FROM public.us_candles_1m WHERE symbol = ANY($1::text[]) AND time >= $2 AND time < $3",
		"retrieved_at IS NOT NULL", "batch_id IS NOT NULL", "session_date IS NOT NULL",
		"session_segment IS NOT NULL", "source IS NOT NULL",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("compare SQL lacks %q: %s", want, selectSQL)
		}
	}
}

// The cleartext loopback request carries the ingest token and must not go
// through a configured proxy.
func TestCleartextTargetsRequestBypassesTheProxy(t *testing.T) {
	var proxied bool
	proxy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		proxied = true
		writer.Write([]byte(targetsAnswer))
	}))
	defer proxy.Close()
	target := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Write([]byte(targetsAnswer))
	}))
	defer target.Close()
	proxyURL, _ := url.Parse(proxy.URL)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	if _, err := FetchUSSymbols(context.Background(), client, target.URL, DefaultTargetsTokenHeader, "fixture-token"); err != nil {
		t.Fatal(err)
	}
	if proxied {
		t.Fatal("the token-bearing cleartext request went through the proxy")
	}
}
