package tossflows

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/tossapi"
	"github.com/mgh3326/fillwire/internal/tossapi/testutil"
)

func fixture(t *testing.T, name string) string {
	t.Helper()
	body, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestCollectorSpecExamples(t *testing.T) {
	investors := fixture(t, "investors")
	sectors := fixture(t, "sectors")
	stocks := fixture(t, "stocks")
	rankings := fixture(t, "rankings")
	status := http.StatusOK
	calls := make(map[string]int)
	client := tossapi.NewFlowClient(tokenSource(func(_ context.Context) (string, error) { return "test-token", nil }),
		tossapi.WithHTTPClient(&http.Client{Transport: testutil.RoundTripperFunc(func(r *http.Request) (*http.Response, error) {
			calls[r.URL.Path]++
			var body string
			code := http.StatusOK
			switch r.URL.Path {
			case "/api/v1/rankings/investor-trading":
				body, code = investors, status
			case "/api/v1/sectors":
				body = sectors
			case "/api/v1/sectors/rankings":
				q := r.URL.Query()
				if q.Get("duration") != "1d" || q.Get("marketCountry") != "KR" ||
					(q.Get("type") != "TOP_GAINERS" && q.Get("type") != "MARKET_TRADING_AMOUNT") {
					t.Errorf("wrong ranking query %v", q)
				}
				body = rankings
			default:
				if !strings.HasSuffix(r.URL.Path, "/stocks") || r.URL.Query().Get("marketCountry") != "KR" {
					t.Errorf("unexpected request %s", r.URL)
				}
				body = stocks
			}
			return testutil.Response(r, code, body, map[string]string{"Content-Type": "application/json"}), nil
		})}))
	var out, log bytes.Buffer
	at := time.Date(2026, 10, 20, 10, 35, 0, 0, kst.Zone)
	target := &drySink{out: json.NewEncoder(&out), investorSeen: make(map[investorKey]bool),
		treeSeen: make(map[string]bool), rankingHash: make(map[string]string)}
	c := collector{investors: client, sectors: client, rankings: client, sink: target,
		calendar: map[string]bool{"2026-10-20": true}, now: func() time.Time { return at },
		stderr: &log, failures: make(map[string]uint64)}
	c.step(t.Context(), at)
	first := out.String()
	for _, want := range []string{`"ranked_at":"2026-10-19T11:17:53Z","provisional":false`,
		`"provisional":true`, `"amount_krw":"65951120500"`, `"trading_amount":null`,
		`"provider_time":null`, `"type":"TOP_GAINERS"`, `"type":"MARKET_TRADING_AMOUNT"`} {
		if !strings.Contains(first, want) {
			t.Errorf("missing %s in %s", want, first)
		}
	}
	c.step(t.Context(), at.Add(time.Minute))
	c.step(t.Context(), at.AddDate(0, 0, 1))
	if out.String() != first || calls["/api/v1/rankings/investor-trading"] != 2 ||
		!strings.Contains(log.String(), "calendar unknown") {
		t.Fatalf("duplicate or unknown-calendar poll: calls=%v log=%s", calls, log.String())
	}
	// Corrupt the last investor and advance an earlier investor's timestamp.
	// Parsing must reject the whole response before even the valid change is written.
	investors = strings.Replace(investors, "10:34:28", "10:35:28", 1)
	valid := investors
	investors = strings.Replace(investors, "120400000000", "invalid", 1)
	c.step(t.Context(), at.Add(2*time.Minute))
	status = http.StatusServiceUnavailable
	c.step(t.Context(), at.Add(3*time.Minute))
	if out.String() != first || c.failures["investors"] != 2 {
		t.Fatalf("failed response wrote data or was uncounted: %s", log.String())
	}
	status = http.StatusOK
	investors = valid
	at = at.Add(9*time.Hour + 25*time.Minute)
	c.step(t.Context(), at)
	last := strings.TrimPrefix(out.String(), first)
	if strings.Count(last, `"ranked_at"`) != 2 || !strings.Contains(last, `"provisional":false`) {
		t.Fatalf("expected changed foreign sides only at 20:00, got %s", last)
	}

	out.Reset()
	morning := time.Date(2026, 10, 20, 7, 0, 0, 0, kst.Zone)
	c.stepTree(t.Context(), morning.Add(-time.Minute))
	c.stepTree(t.Context(), morning)
	c.stepTree(t.Context(), morning)
	c.stepTree(t.Context(), morning.AddDate(0, 0, 1))
	tree := out.String()
	if strings.Count(tree, "content_sha256") != 1 || !strings.Contains(tree, `"members":["000660","005930"]`) ||
		calls["/api/v1/sectors"] != 2 {
		t.Fatalf("unexpected tree snapshots: %s (%v)", tree, calls)
	}
	stocks = strings.Replace(stocks, "000660", "000661", 1)
	c.stepTree(t.Context(), morning.AddDate(0, 0, 2))
	if strings.Count(out.String(), "content_sha256") != 2 {
		t.Fatalf("membership change was lost: %s", out.String())
	}

	tree = out.String()
	stocks = strings.Replace(stocks, "000661", "bad", 1)
	c.stepTree(t.Context(), morning.AddDate(0, 0, 3))
	if out.String() != tree || c.failures["sector_tree"] != 1 {
		t.Fatalf("invalid members wrote a tree: %s (%s)", out.String(), log.String())
	}

	out.Reset()
	original := rankings
	rankings = strings.Replace(rankings, "2411000000000", "9007199254740993.15", 1)
	c.step(t.Context(), at.Add(time.Minute))
	rankings = original
	c.step(t.Context(), at.Add(2*time.Minute))
	if strings.Count(out.String(), `"kind":"sector_rankings"`) != 4 ||
		!strings.Contains(out.String(), `"trading_amount":"9007199254740993.15"`) {
		t.Fatalf("ranking reversion or exact amount was lost: %s", out.String())
	}
}

func TestValidUnavailableInvestor(t *testing.T) {
	var envelope struct{ Result json.RawMessage }
	if err := json.Unmarshal([]byte(fixture(t, "investors-unavailable")), &envelope); err != nil {
		t.Fatal(err)
	}
	got, err := parseInvestors(envelope.Result, true)
	if err != nil || len(got) != 4 {
		t.Fatalf("unavailable investor: %v, %v", got, err)
	}
	for _, snapshot := range got {
		if snapshot.Investor == "institution" {
			t.Fatal("unavailable institution was written")
		}
	}
}

func TestModesRefusePartialConfiguration(t *testing.T) {
	o, err := parseOptions(nil, io.Discard)
	if err != nil || o.mode != "dry" {
		t.Fatalf("default: %+v %v", o, err)
	}
	o.mode = "write"
	err = run(t.Context(), o, func(string) string { return "" }, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "writer DSN") {
		t.Fatalf("write without DSN: %v", err)
	}
	err = run(t.Context(), o, func(string) string { return "configured" }, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "-calendar") {
		t.Fatalf("write without calendar: %v", err)
	}
}

func TestDryModeStartsWithCompleteConfiguration(t *testing.T) {
	options, err := parseOptions([]string{
		"-gatewayd-url", "http://127.0.0.1:1",
		"-gatewayd-token-env", "GATEWAY_TEST_TOKEN",
	}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	getenv := func(name string) string {
		if name == "GATEWAY_TEST_TOKEN" {
			return "test-token"
		}
		return ""
	}
	if err := run(ctx, options, getenv, io.Discard, io.Discard); err != nil {
		t.Fatalf("dry mode startup: %v", err)
	}
}
