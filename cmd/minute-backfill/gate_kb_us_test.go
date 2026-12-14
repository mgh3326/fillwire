package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
)

// kbUSNow is after the 2026-12-11 US close: the gate window is the whole
// regular session, so KB's 15-minute feed delay cannot leave a recent gap.
func kbUSNow() time.Time { return time.Date(2026, 12, 11, 17, 0, 0, 0, marketminute.Eastern) }

// kbUSRoundTrip serves one canned GSC10060 answer and records the requests.
type kbUSRoundTrip func(*http.Request) (*http.Response, error)

func (f kbUSRoundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

// kbUSSessionRows builds the GSC10060 out2 rows of one full regular session
// (09:30-15:59 ET) whose OHLCV equal usSessionBars below.
func kbUSSessionRows(t *testing.T) []map[string]any {
	t.Helper()
	rows := make([]map[string]any, 0, 390)
	open := time.Date(2026, 12, 11, 9, 30, 0, 0, marketminute.Eastern)
	for index := 0; index < 390; index++ {
		at := open.Add(time.Duration(index) * time.Minute)
		rows = append(rows, map[string]any{
			"dt": at.Format("20060102"), "tm": at.Format("150405"),
			"opn_prc_p4": " 100.0000", "hgh_prc_p4": " 105.0000", "lw_prc_p4": "  99.0000",
			"cls_prc_p4": fmt.Sprintf(" %8.4f", 100.5+float64(index)*0.01),
			"vlm":        "1000", "dl_tw_amt": "100000",
		})
	}
	return rows
}

func kbUSAnswer(t *testing.T) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"dataHeader": map[string]string{"resultCode": "200", "processFlag": "A", "processCode": "0024"},
		"dataBody":   map[string]any{"mrkt_prc_clsf": "15분지연", "out2": kbUSSessionRows(t)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// usSessionBars is the KIS side of the same session: every regular minute
// with the values kbUSSessionRows serves.
func usSessionBars(symbol, source string, item sourcepool.Item) []marketminute.Bar {
	n := int(item.To.Sub(item.From) / time.Minute)
	bars := make([]marketminute.Bar, 0, n)
	for index := 0; index < n; index++ {
		at := item.From.Add(time.Duration(index) * time.Minute)
		bars = append(bars, marketminute.Bar{
			TimeUTC: at, SessionDate: marketminute.SessionDate("us", at), Symbol: symbol, Venue: item.Venue,
			SessionSegment: marketminute.SegmentUSRegular, Source: source,
			Open: "100.0000", High: "105.0000", Low: "99.0000",
			Close: fmt.Sprintf("%.4f", 100.5+float64(index)*0.01), Volume: "1000",
		})
	}
	return bars
}

// The pool check takes KB's pools from the real source, not a fixture.
func TestGateKBCandidateDeclaresKRXRegularAndUSRegular(t *testing.T) {
	o := gateArgs("")
	o.source = sourcepool.SourceKB
	pools, _, err := gateCandidate(o, gateCalendar(t), gateNow, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	want := []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolUSRegular}
	if len(pools) != len(want) || pools[0] != want[0] || pools[1] != want[1] {
		t.Fatalf("KB pools = %v, want %v", pools, want)
	}
}

// (KB, us_regular) runs the real kbchart adapter against a canned
// GSC10060 answer and passes only through a passed gate entry backed by
// the written report.
func TestGateKBUSRegularPassesThroughTheRealAdapter(t *testing.T) {
	var requests int
	body := kbUSAnswer(t)
	candidate := &kbchart.Source{Enabled: true, Tokens: gateStaticToken{}, Calendar: gateCalendar(t), Clock: kbUSNow,
		IPAddr: "127.0.0.1", MACAddr: "00-00-00-00-00-00",
		HTTP: &http.Client{Transport: kbUSRoundTrip(func(request *http.Request) (*http.Response, error) {
			requests++
			if !strings.HasSuffix(request.URL.Path, "/api/v1/gsc10060") {
				t.Errorf("request path %s", request.URL.Path)
			}
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(string(body))), Request: request}, nil
		})}}
	reference := &gateFixtureSource{name: sourcepool.SourceKIS, host: sourcepool.HostLive, pools: sourcepool.Pools(),
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: usSessionBars(item.Symbol, sourcepool.SourceKIS, item)}
		}}
	out := filepath.Join(t.TempDir(), "report.json")
	o := gateArgs(out)
	o.source, o.pool, o.venue = sourcepool.SourceKB, string(sourcepool.PoolUSRegular), "NASD"
	o.symbols = "MSFT"
	getenv := func(key string) string {
		switch key {
		case "KB_CHART_IP_ADDR":
			return "127.0.0.1"
		case "KB_CHART_MAC_ADDR":
			return "00-00-00-00-00-00"
		}
		return ""
	}
	var stdout strings.Builder
	err := gateRun(t.Context(), o, gateCalendar(t), gateHooksFor(reference, candidate, nil), kbUSNow, getenv, &stdout)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "verdict=passed") {
		t.Fatalf("verdict line: %q", stdout.String())
	}
	if requests != 1 {
		t.Fatalf("%d GSC10060 requests, want one page", requests)
	}
	report, err := sourcepool.ReadReport(out)
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != sourcepool.VerdictPass || report.Source != sourcepool.SourceKB || report.Pool != sourcepool.PoolUSRegular || report.Host != sourcepool.HostLive {
		t.Fatalf("report: %+v", report)
	}
	if report.Overlap != 390 || report.Matched != 390 {
		t.Fatalf("overlap %d matched %d, want the full session", report.Overlap, report.Matched)
	}
	passed, err := sourcepool.NewGate([]sourcepool.GateEntry{
		{Source: sourcepool.SourceKB, Pool: sourcepool.PoolUSRegular, State: sourcepool.GatePassed, Report: out},
	}, []sourcepool.Source{reference, candidate}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !passed.Admitted(candidate, sourcepool.PoolUSRegular) {
		t.Fatal("gate did not admit KB on us_regular with a passed report")
	}
	if passed.Admitted(candidate, sourcepool.PoolKRXRegular) || passed.Admitted(candidate, sourcepool.PoolUSDay) {
		t.Fatal("a us_regular report admitted KB on another pool")
	}
}
