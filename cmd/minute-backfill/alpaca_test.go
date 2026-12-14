package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/charttokens"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/alpacachart"
)

// alpacaFake answers every Alpaca bars request with the given body and
// records the requests, so a test can see host, path and query.
type alpacaFake struct {
	mu       sync.Mutex
	body     string
	requests []*http.Request
}

func (f *alpacaFake) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.requests = append(f.requests, r)
	f.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: r,
		Body: io.NopCloser(strings.NewReader(f.body))}, nil
}

// useAlpacaFake routes the Alpaca adapter's transport to fake for one test.
func useAlpacaFake(t *testing.T, fake http.RoundTripper) {
	t.Helper()
	previous := alpacaTransport
	alpacaTransport = fake
	t.Cleanup(func() { alpacaTransport = previous })
}

func alpacaEnv(t *testing.T) {
	t.Helper()
	t.Setenv(alpacaKeyEnv, "paper-key-fixture")
	t.Setenv(alpacaSecretEnv, "paper-secret-fixture")
	// Any token path would fail loudly: no cache, no access token.
	t.Setenv("ALPACA_ACCESS_TOKEN", "")
	t.Setenv("ALPACA_TOKEN_CACHE_KEY", "")
	t.Setenv("BACKFILL_TOKEN_REDIS_URL", "")
}

// alpacaUSBars makes n closed SIP minutes from start in Alpaca's JSON shape.
func alpacaUSBars(start time.Time, n int) (string, []marketminute.Bar) {
	rows := make([]string, 0, n)
	bars := make([]marketminute.Bar, 0, n)
	for i := range n {
		at := start.Add(time.Duration(i) * time.Minute)
		rows = append(rows, fmt.Sprintf(`{"t":%q,"o":421.10,"h":421.80,"l":420.95,"c":421.50,"v":1000,"n":5,"vw":421.4}`, at.Format(time.RFC3339)))
		bars = append(bars, marketminute.Bar{TimeUTC: at, SessionDate: marketminute.SessionDate("us", at), Symbol: "MSFT", Venue: "NASD",
			SessionSegment: marketminute.SegmentUSRegular, Source: sourcepool.SourceKIS,
			Open: "421.1", High: "421.8", Low: "420.95", Close: "421.5", Volume: "1000"})
	}
	return `{"bars":[` + strings.Join(rows, ",") + `],"next_page_token":null}`, bars
}

func TestAlpacaIsRefusedByRunBeforeAnyCredentialOrStore(t *testing.T) {
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// No research DSN and no tokens: the refusal must come before both.
	t.Setenv("RESEARCH_PG_DSN", "")
	t.Setenv("BACKFILL_TOKEN_REDIS_URL", "")
	useAlpacaFake(t, &alpacaFake{})
	err := run(t.Context(), []string{"run", "--calendar", calendar, "--market", "us", "--venues", "COMBINED",
		"--symbols", "MSFT", "--from", "2026-12-11", "--to", "2026-12-11",
		"--verified", "ALPACA:COMBINED:2026-12-11=evidence"}, io.Discard, io.Discard, time.Now)
	if !errors.Is(err, alpacachart.ErrComparisonOnly) {
		t.Fatalf("run with --verified ALPACA: err = %v, want ErrComparisonOnly", err)
	}
}

func TestAlpacaProbeIsSelectableAndNeedsNoToken(t *testing.T) {
	alpacaEnv(t)
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	o, err := parse("probe", []string{"--calendar", calendar, "--market", "us", "--sources", "alpaca", "--symbols", "MSFT"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	names, _, err := selected("probe", o)
	if err != nil || len(names) != 1 || names[0] != sourcepool.SourceAlpaca {
		t.Fatalf("selected = %v, %v", names, err)
	}
	// 2026-12-11 04:00 to 20:00 ET is 09:00Z to 01:00Z; the request time is
	// after the window, so the whole window is settled.
	body, _ := alpacaUSBars(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), 3)
	fake := &alpacaFake{body: body}
	useAlpacaFake(t, fake)
	var stdout strings.Builder
	now := func() time.Time { return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) }
	err = run(t.Context(), []string{"probe", "--calendar", calendar, "--market", "us", "--sources", "ALPACA", "--symbols", "MSFT", "--days", "2026-12-11"},
		&stdout, io.Discard, now)
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if !strings.Contains(stdout.String(), `"source":"ALPACA"`) {
		t.Fatalf("probe output %q", stdout.String())
	}
	if len(fake.requests) == 0 {
		t.Fatal("no request reached the fake data host")
	}
	for _, request := range fake.requests {
		query := request.URL.Query()
		if request.URL.Host != alpacachart.Host || request.URL.Path != "/v2/stocks/MSFT/bars" ||
			query.Get("feed") != "sip" || query.Get("adjustment") != "raw" {
			t.Fatalf("request %s %s", request.Method, request.URL)
		}
		if request.Header.Get("APCA-API-KEY-ID") != "paper-key-fixture" || request.Header.Get("APCA-API-SECRET-KEY") != "paper-secret-fixture" {
			t.Fatal("Alpaca credential headers missing")
		}
	}
	if strings.Contains(stdout.String(), "paper-secret-fixture") || strings.Contains(stdout.String(), "paper-key-fixture") {
		t.Fatal("probe output carries a credential")
	}
}

func TestAlpacaGateOpensNoTokenAndEnforcesTheCut(t *testing.T) {
	alpacaEnv(t)
	now := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC) // 10:00 ET, the session is open
	// The fake serves every minute of the window, including minutes too new
	// for the 15-minute cut; the adapter must drop those.
	body, _ := alpacaUSBars(time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC), 30)
	fake := &alpacaFake{body: body}
	useAlpacaFake(t, fake)
	reference := &gateFixtureSource{name: sourcepool.SourceKIS, host: sourcepool.HostLive, pools: sourcepool.Pools(),
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			_, bars := alpacaUSBars(item.From, int(item.To.Sub(item.From)/time.Minute))
			return sourcepool.Result{Bars: bars}
		}}
	var tokenNames []string
	hooks := gateHooks{
		openToken: func(name string) (charttokens.Source, error) {
			tokenNames = append(tokenNames, name)
			if name == sourcepool.SourceAlpaca {
				return nil, errors.New("gate must not open an Alpaca token")
			}
			return gateStaticToken{}, nil
		},
		reference: func(charttokens.Source, *marketminute.Calendar, func() time.Time, func(string) string) (sourcepool.Source, error) {
			return reference, nil
		},
	}
	o := gateArgs(filepath.Join(t.TempDir(), "report.json"))
	o.source, o.venue = sourcepool.SourceAlpaca, "NASD"
	o.pool = string(sourcepool.PoolUSRegular)
	o.symbols = "MSFT"
	var stdout strings.Builder
	if err := gateRun(t.Context(), o, gateCalendar(t), hooks, func() time.Time { return now }, os.Getenv, &stdout); err != nil {
		t.Fatalf("gate: %v", err)
	}
	for _, name := range tokenNames {
		if name == sourcepool.SourceAlpaca {
			t.Fatalf("gate opened tokens %v", tokenNames)
		}
	}
	report, err := sourcepool.ReadReport(o.out)
	if err != nil {
		t.Fatal(err)
	}
	if report.Source != sourcepool.SourceAlpaca || report.Pool != sourcepool.PoolUSRegular {
		t.Fatalf("report %+v", report)
	}
	cut := now.Add(-alpacachart.SafetyDelay)
	for _, request := range fake.requests {
		if got := request.URL.Query().Get("end"); got != cut.Format(time.RFC3339) {
			t.Fatalf("request end %s, want the 15-minute cut %s", got, cut.Format(time.RFC3339))
		}
	}
}
