package kistape

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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
		{"market":"kr","symbol":"005930","venue":"KRX"},
		{"market":"us","symbol":"BRK-B","venue":"NYSE"}
	]}`)
	targets, err := LoadTargetsFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 || targets[1].Symbol != "BRK.B" {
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
		"duplicate":   `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"},{"market":"kr","symbol":"005930","venue":"KRX"}]}`,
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

func TestFetchTargets(t *testing.T) {
	var queries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		switch r.URL.Query().Get("market") {
		case "kr":
			w.Write([]byte(`{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`))
		case "us":
			w.Write([]byte(`{"targets":[{"market":"us","symbol":"NVDA","venue":"NASD"}]}`))
		default:
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(server.Close)

	targets, err := FetchTargets(context.Background(), server.Client(), server.URL+"/trading/api/research-minutes/targets")
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 || targets[0].Market != "kr" || targets[1].Venue != "NASD" {
		t.Fatalf("targets = %+v", targets)
	}
	if len(queries) != 2 || !strings.Contains(queries[0], "market=kr") || !strings.Contains(queries[1], "market=us") {
		t.Fatalf("queries = %v", queries)
	}
}

func TestFetchTargetsHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
	}))
	t.Cleanup(server.Close)
	if _, err := FetchTargets(context.Background(), server.Client(), server.URL); err == nil {
		t.Fatal("expected fetch failure")
	}
}
