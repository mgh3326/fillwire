package kistape

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func writeTargets(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadTargetsFile(t *testing.T) {
	path := writeTargets(t, `{"targets":[
		{"market":"kr","symbol":"005930","venue":"KRX","nxt_eligible":true},
		{"market":"us","symbol":"BRK-B","venue":"NYSE"}
	]}`)
	targets, err := LoadTargetsFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 || !targets[0].NXTEligible || targets[1].Symbol != "BRK.B" {
		t.Fatalf("targets = %+v", targets)
	}
	if key := targets[1].registrations()[0][1]; key != "DNYSBRK/B" {
		t.Fatalf("subscription key = %s", key)
	}
}

func TestLoadTargetsRejects(t *testing.T) {
	for name, body := range map[string]string{
		"empty":       `{"targets":[]}`,
		"nxt venue":   `{"targets":[{"market":"kr","symbol":"005930","venue":"NTX"}]}`,
		"bad symbol":  `{"targets":[{"market":"kr","symbol":"00593","venue":"KRX"}]}`,
		"unknown key": `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX","note":"x"}]}`,
		"duplicate":   `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"},{"market":"kr","symbol":"005930","venue":"KRX","nxt_eligible":true}]}`,
		"not json":    `nope`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadTargetsFile(writeTargets(t, body)); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
}

func TestValidateTargetsURL(t *testing.T) {
	for raw, ok := range map[string]bool{
		"https://auto-trader.example/trading/api/research-minutes/targets": true,
		"http://127.0.0.1:8000/trading/api/research-minutes/targets":       true,
		"http://auto-trader.example/trading/api/research-minutes/targets":  false,
		"ftp://127.0.0.1/targets":                     false,
		"https://user:pw@auto-trader.example/targets": false,
		"not a url": false,
	} {
		if err := ValidateTargetsURL(raw); (err == nil) != ok {
			t.Errorf("%q: ok=%v err=%v", raw, ok, err)
		}
	}
}

func TestFetchTargetsEndpointContract(t *testing.T) {
	// The real hk 6343 endpoint: token header on every request, the
	// targets_report shape (targeted_symbols, no venue), and no redirect.
	var headers []string
	var skipped []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers = append(headers, r.Header.Get(DefaultTargetsTokenHeader))
		switch r.URL.Query().Get("market") {
		case "kr":
			w.Write([]byte(`{"targeted_symbols":["005930","000660"],"nxt_eligible":["005930","035420"],"targets_by_origin":{"kis_holdings":2},"targets_tiers":[],"targets_cuts":[],"market":"kr","generated_at":"2026-11-29T00:00:00+00:00","errors":[]}`))
		case "us":
			w.Write([]byte(`{"targeted_symbols":["NVDA","BRK.B","TSLA"],"targets_by_origin":{"kis_holdings":3},"market":"us","errors":[]}`))
		default:
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(server.Close)

	venues := map[string]string{"NVDA": "NASD", "BRK.B": "NYSE"}
	targets, err := FetchTargets(context.Background(), server.Client(), server.URL+"/targets",
		DefaultTargetsTokenHeader, "test-token", venues,
		func(msg string, kv ...any) { skipped = append(skipped, msg) })
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 4 {
		t.Fatalf("targets = %+v", targets)
	}
	for i, target := range targets[:2] {
		if target.Market != "kr" || target.Venue != "KRX" || target.NXTEligible != (i == 0) {
			t.Fatalf("kr target = %+v", target)
		}
	}
	if targets[2].Symbol != "NVDA" || targets[2].Venue != "NASD" || targets[3].Symbol != "BRK.B" || targets[3].Venue != "NYSE" {
		t.Fatalf("us targets = %+v", targets[2:])
	}
	if len(skipped) != 1 {
		t.Fatalf("unmapped US symbol must warn once: %v", skipped)
	}
	if len(headers) != 2 || headers[0] != "test-token" || headers[1] != "test-token" {
		t.Fatalf("token headers = %v", headers)
	}
}

func TestFetchTargetsNoRedirect(t *testing.T) {
	var reached atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		w.Header().Set("Location", "http://169.254.169.254/latest")
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(server.Close)
	if _, err := FetchTargets(context.Background(), server.Client(), server.URL, "h", "tok", nil, nil); err == nil {
		t.Fatal("redirect must not be followed")
	}
	if reached.Load() != 1 { // the first market's fetch refused the redirect
		t.Fatalf("requests = %d", reached.Load())
	}
}

func TestFetchTargetsCompatibleSchema(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("market") == "kr" {
			w.Write([]byte(`{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`))
			return
		}
		w.Write([]byte(`{"targeted_symbols":[]}`))
	}))
	t.Cleanup(server.Close)
	targets, err := FetchTargets(context.Background(), server.Client(), server.URL, "", "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0].Symbol != "005930" {
		t.Fatalf("targets = %+v", targets)
	}
}

func TestFetchTargetsErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
	}))
	t.Cleanup(server.Close)
	err := func() error {
		_, err := FetchTargets(context.Background(), server.Client(), server.URL, "", "", nil, nil)
		return err
	}()
	if err == nil || errors.Is(err, ErrTargetsInvalid) {
		t.Fatalf("503 must stay retriable, got %v", err)
	}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"targeted_symbols":"nope"}`))
	}))
	t.Cleanup(bad.Close)
	if _, err := FetchTargets(context.Background(), bad.Client(), bad.URL, "", "", nil, nil); !errors.Is(err, ErrTargetsInvalid) {
		t.Fatalf("malformed payload must be ErrTargetsInvalid, got %v", err)
	}
}

func TestLoadUSVenues(t *testing.T) {
	path := writeTargets(t, `{"NVDA":"NASD","BRK-B":"NYSE"}`)
	path = strings.Replace(path, "targets.json", "venues.json", 1)
	if err := os.WriteFile(path, []byte(`{"NVDA":"NASD","BRK-B":"NYSE"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	venues, err := LoadUSVenues(path)
	if err != nil {
		t.Fatal(err)
	}
	if venues["NVDA"] != "NASD" || venues["BRK.B"] != "NYSE" {
		t.Fatalf("venues = %v", venues)
	}
	bad := strings.Replace(path, "venues.json", "bad.json", 1)
	if err := os.WriteFile(bad, []byte(`{"NVDA":"LSE"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadUSVenues(bad); err == nil {
		t.Fatal("unknown venue must reject")
	}
}
