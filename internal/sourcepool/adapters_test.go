package sourcepool_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kissource"
	"github.com/mgh3326/fillwire/internal/sourcepool/kiwoomchart"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func serveFile(t *testing.T, path string) *http.Client {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(data)), Request: request}, nil
	})}
}

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "t", nil }
func (staticTokens) Reject(context.Context, string)        {}

// kisReader answers the KIS domestic page for the same five minutes the
// Kiwoom and KB fixtures carry.
type kisReader struct{}

// KISHost says the fixture reader stands for the live host.
func (kisReader) KISHost() string { return marketminute.DefaultHost }

func (kisReader) Fetch(context.Context, marketminute.Target) marketminute.FetchResult {
	s := func(v string) *string { return &v }
	return marketminute.FetchResult{StatusCode: 200, Rows: []marketminute.FrameRow{
		{DateTime: "2026-11-30 09:04", Open: s("78850"), High: s("78950"), Low: s("78850"), Close: s("78900"), Volume: s("980"), Value: s("3984220250")},
		{DateTime: "2026-11-30 09:03", Open: s("78800"), High: s("78900"), Low: s("78800"), Close: s("78850"), Volume: s("1520"), Value: s("3906898250")},
		{DateTime: "2026-11-30 09:02", Open: s("78850"), High: s("78900"), Low: s("78800"), Close: s("78800"), Volume: s("2210"), Value: s("3787046250")},
		{DateTime: "2026-11-30 09:01", Open: s("78900"), High: s("79000"), Low: s("78800"), Close: s("78850"), Volume: s("3105"), Value: s("3612898250")},
		{DateTime: "2026-11-30 09:00", Open: s("79000"), High: s("79100"), Low: s("78900"), Close: s("78900"), Volume: s("45210"), Value: s("3368069000")},
	}}
}

// TestFixturesOfEveryKRAdapterAgreeWithKIS runs the real equivalence path
// over the KIS reader and the Kiwoom and KB adapters reading their fixtures:
// after each adapter's own normalisation (direction signs, padding, labels)
// the closed bars must equal KIS's to the tick and share.
func TestFixturesOfEveryKRAdapterAgreeWithKIS(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	clock := func() time.Time { return time.Date(2026, 11, 30, 9, 4, 15, 0, kst.Zone) }
	kis := &kissource.Source{Reader: kisReader{}, Calendar: calendar, Clock: clock}
	kiwoom := &kiwoomchart.Source{Enabled: true, Tokens: staticTokens{}, HTTP: serveFile(t, "kiwoomchart/testdata/ka10080_minute.json"), Calendar: calendar, Clock: clock}
	kb := &kbchart.Source{Enabled: true, Tokens: staticTokens{}, HTTP: serveFile(t, "kbchart/testdata/ivs11560_minute.json"), Calendar: calendar, Clock: clock,
		IPAddr: "127.0.0.1", MACAddr: "00-00-00-00-00-00"}
	sources := []sourcepool.Source{kis, kiwoom, kb}
	limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1})
	if err != nil {
		t.Fatal(err)
	}
	item := sourcepool.Item{Pool: sourcepool.PoolKRXRegular, Symbol: "005930", Venue: "KRX", Class: "kospi",
		From: time.Date(2026, 11, 30, 9, 0, 0, 0, kst.Zone).UTC(), To: time.Date(2026, 11, 30, 9, 30, 0, 0, kst.Zone).UTC()}
	for _, candidate := range []sourcepool.Source{kiwoom, kb} {
		run := &sourcepool.Equivalence{Reference: kis, Candidate: candidate, Limiter: limiter, MinOverlap: 4, Now: clock}
		report, err := run.Run(context.Background(), sourcepool.PoolKRXRegular, []sourcepool.Item{item})
		if err != nil {
			t.Fatal(err)
		}
		if report.Verdict != sourcepool.VerdictPass || report.Overlap != 4 || report.Matched != 4 || report.ReferenceBars != 4 {
			t.Fatalf("%s against KIS: %+v", candidate.Name(), report)
		}
	}
}

// forbiddenDeps is the order, account and execution side of the fleet.
var forbiddenDeps = []string{
	"github.com/mgh3326/fillwire/internal/kislive",
	"github.com/mgh3326/fillwire/internal/kismockedge",
	"github.com/mgh3326/fillwire/internal/kismockread",
	"github.com/mgh3326/fillwire/internal/exec",
	"github.com/mgh3326/fillwire/internal/execmockcmd",
	"github.com/mgh3326/fillwire/internal/execsimcmd",
	"github.com/mgh3326/fillwire/internal/execupbitcmd",
	"github.com/mgh3326/fillwire/internal/upbitpriv",
	"github.com/mgh3326/fillwire/internal/alpaca",
	"github.com/mgh3326/fillwire/internal/kiwoomws",
	"github.com/mgh3326/fillwire/internal/nhplugws",
	"github.com/mgh3326/fillwire/internal/gokis/kis/domestic",
	"github.com/mgh3326/fillwire/internal/gokis/kis/overseas",
}

func TestImportClosureStaysReadOnly(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", "./...").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	deps := strings.Fields(string(out))
	seen := map[string]bool{}
	for _, dep := range deps {
		seen[dep] = true
		for _, forbidden := range forbiddenDeps {
			if dep == forbidden || strings.HasPrefix(dep, forbidden+"/") {
				t.Errorf("the source pool links %s", dep)
			}
		}
	}
	for _, own := range []string{"sourcepool", "sourcepool/kiwoomchart", "sourcepool/kbchart", "sourcepool/nhchart", "sourcepool/tosschart", "sourcepool/kissource"} {
		if !seen["github.com/mgh3326/fillwire/internal/"+own] {
			t.Fatalf("%s missing from the dependency list; the scan would pass vacuously", own)
		}
	}
}
