package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/charttokens"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// gateFixtureSource is a sourcepool.Source driven by canned bars.
type gateFixtureSource struct {
	name  string
	host  sourcepool.Host
	pools []sourcepool.Pool
	fetch func(context.Context, sourcepool.Item) sourcepool.Result
}

func (f *gateFixtureSource) Name() string          { return f.name }
func (f *gateFixtureSource) Host() sourcepool.Host { return f.host }
func (f *gateFixtureSource) Pools() []sourcepool.Pool {
	return f.pools
}
func (f *gateFixtureSource) Budget() ratebudget.Provider {
	limit := ratebudget.Limit{Rate: 1000, Burst: 1000}
	return ratebudget.Provider{Name: f.name, AccountRef: "test", Limit: limit,
		Endpoints: []ratebudget.Endpoint{{Name: "CHART|/chart", Limit: limit}}}
}
func (f *gateFixtureSource) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: f.name, AccountRef: "test", Endpoint: "CHART|/chart"}, nil
}
func (f *gateFixtureSource) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	return f.fetch(ctx, item)
}

type gateStaticToken struct{}

func (gateStaticToken) Token(context.Context) (string, error) { return "t", nil }
func (gateStaticToken) Reject(context.Context, string)        {}
func (gateStaticToken) Invalidate(string)                     {}

type gateDiagnosticError struct{}

func (gateDiagnosticError) Error() string {
	return "stage=token_acquisition error_class=token_unavailable"
}
func (gateDiagnosticError) DiagnosticStage() string { return "token_acquisition" }
func (gateDiagnosticError) DiagnosticClass() string { return "token_unavailable" }

// gateNow is mid-session of a KRX trading day: 2026-11-30 12:00 KST.
func gateNow() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, kst.Zone) }

func gateBars(symbol, source string, item sourcepool.Item, differ map[int]string) []marketminute.Bar {
	n := int(item.To.Sub(item.From) / time.Minute)
	bars := make([]marketminute.Bar, 0, n)
	for index := 0; index < n; index++ {
		at := item.From.Add(time.Duration(index) * time.Minute)
		close_ := strconv.Itoa(70000 + index)
		if override, ok := differ[index]; ok {
			close_ = override
		}
		// An NXT item's bars carry an NXT segment; a KRX item's bars the regular one.
		segment := marketminute.SegmentKRXRegular
		if item.Pool == sourcepool.PoolNXT {
			segment = marketminute.SegmentNXTOverlap
		}
		bars = append(bars, marketminute.Bar{
			TimeUTC: at, SessionDate: marketminute.SessionDate("kr", at), Symbol: symbol, Venue: item.Venue,
			SessionSegment: segment, Source: source,
			Open: "70000", High: "70100", Low: "69900", Close: close_, Volume: "1000",
		})
	}
	return bars
}

func gateHooksFor(ref, cand sourcepool.Source, tokenCalls *int) gateHooks {
	return gateHooks{
		openToken: func(name string) (charttokens.Source, error) {
			if tokenCalls != nil {
				*tokenCalls++
			}
			return gateStaticToken{}, nil
		},
		reference: func(charttokens.Source, *marketminute.Calendar, func() time.Time, func(string) string) (sourcepool.Source, error) {
			return ref, nil
		},
		candidate: func(charttokens.Source) (sourcepool.Source, error) {
			return cand, nil
		},
	}
}

func gateCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

func gateArgs(out string) gateOptions {
	return gateOptions{source: "KIWOOM", pool: string(sourcepool.PoolKRXRegular), symbols: "005930", out: out, kbClass: "kospi"}
}

func TestGateWritesPassingReportAcceptedByNewGate(t *testing.T) {
	reference := &gateFixtureSource{name: sourcepool.SourceKIS, host: sourcepool.HostLive, pools: sourcepool.Pools(),
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKIS, item, nil)}
		}}
	candidate := &gateFixtureSource{name: sourcepool.SourceKiwoom, host: sourcepool.HostLive, pools: []sourcepool.Pool{sourcepool.PoolKRXRegular},
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKiwoom, item, nil)}
		}}
	out := filepath.Join(t.TempDir(), "report.json")
	var stdout strings.Builder
	err := gateRun(t.Context(), gateArgs(out), gateCalendar(t), gateHooksFor(reference, candidate, nil), gateNow, func(string) string { return "" }, &stdout)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "verdict=passed") {
		t.Fatalf("verdict line: %q", stdout.String())
	}
	report, err := sourcepool.ReadReport(out)
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != sourcepool.VerdictPass || report.Source != sourcepool.SourceKiwoom || report.Pool != sourcepool.PoolKRXRegular {
		t.Fatalf("report: %+v", report)
	}
	if report.Overlap < sourcepool.DefaultMinOverlap || report.Matched != report.Overlap {
		t.Fatalf("overlap %d matched %d", report.Overlap, report.Matched)
	}
	gate, err := sourcepool.NewGate([]sourcepool.GateEntry{
		{Source: sourcepool.SourceKiwoom, Pool: sourcepool.PoolKRXRegular, State: sourcepool.GatePassed, Report: out},
	}, []sourcepool.Source{reference, candidate}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !gate.Admitted(candidate, sourcepool.PoolKRXRegular) {
		t.Fatal("gate did not admit the candidate")
	}
}

func TestGateDifferingMinuteYieldsFailedReport(t *testing.T) {
	reference := &gateFixtureSource{name: sourcepool.SourceKIS, host: sourcepool.HostLive, pools: sourcepool.Pools(),
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKIS, item, nil)}
		}}
	candidate := &gateFixtureSource{name: sourcepool.SourceKiwoom, host: sourcepool.HostLive, pools: []sourcepool.Pool{sourcepool.PoolKRXRegular},
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKiwoom, item, map[int]string{3: "99999"})}
		}}
	out := filepath.Join(t.TempDir(), "report.json")
	var stdout strings.Builder
	err := gateRun(t.Context(), gateArgs(out), gateCalendar(t), gateHooksFor(reference, candidate, nil), gateNow, func(string) string { return "" }, &stdout)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "verdict=failed") {
		t.Fatalf("verdict line: %q", stdout.String())
	}
	report, err := sourcepool.ReadReport(out)
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != sourcepool.VerdictFail || report.MismatchCount != 1 {
		t.Fatalf("report: %+v", report)
	}
}

func TestGatePrintsCandidateFailureStageAndClass(t *testing.T) {
	reference := &gateFixtureSource{name: sourcepool.SourceKIS, host: sourcepool.HostLive, pools: sourcepool.Pools(),
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKIS, item, nil)}
		}}
	candidate := &gateFixtureSource{name: sourcepool.SourceKB, host: sourcepool.HostLive, pools: []sourcepool.Pool{sourcepool.PoolKRXRegular},
		fetch: func(context.Context, sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Err: gateDiagnosticError{}}
		}}
	o := gateArgs(filepath.Join(t.TempDir(), "report.json"))
	o.source = sourcepool.SourceKB
	var stdout strings.Builder
	err := gateRun(t.Context(), o, gateCalendar(t), gateHooksFor(reference, candidate, nil), gateNow,
		func(key string) string {
			if key == "KB_CHART_IP_ADDR" {
				return "127.0.0.1"
			}
			if key == "KB_CHART_MAC_ADDR" {
				return "00-00-00-00-00-00"
			}
			return ""
		}, &stdout)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"verdict=failed", "stage=token_acquisition", "error_class=token_unavailable"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("gate output %q missing %q", stdout.String(), want)
		}
	}
}

func TestGateRejectsMissingKBHeadersBeforeOpeningTokens(t *testing.T) {
	o := gateArgs(filepath.Join(t.TempDir(), "report.json"))
	o.source = sourcepool.SourceKB
	tokenCalls := 0
	err := gateRun(t.Context(), o, gateCalendar(t), gateHooksFor(nil, nil, &tokenCalls), gateNow,
		func(string) string { return "" }, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "KB_CHART_IP_ADDR") || !strings.Contains(err.Error(), "KB_CHART_MAC_ADDR") {
		t.Fatalf("missing header error = %v", err)
	}
	if tokenCalls != 0 {
		t.Fatalf("opened %d tokens before rejecting missing headers", tokenCalls)
	}
}

func TestGateRefusesUnsupportedPoolBeforeAnyRequest(t *testing.T) {
	for _, pair := range [][3]string{
		{sourcepool.SourceKB, string(sourcepool.PoolNXT), ""},
		{sourcepool.SourceToss, string(sourcepool.PoolKRXRegular), ""},
		// us_regular needs --venue; give it so the pool check is what refuses.
		{sourcepool.SourceKiwoom, string(sourcepool.PoolUSRegular), "NASD"},
	} {
		o := gateArgs(filepath.Join(t.TempDir(), "report.json"))
		o.source, o.pool, o.venue = pair[0], pair[1], pair[2]
		tokenCalls := 0
		referenceBuilt := false
		hooks := gateHooks{
			openToken: func(name string) (charttokens.Source, error) {
				tokenCalls++
				return gateStaticToken{}, nil
			},
			reference: func(charttokens.Source, *marketminute.Calendar, func() time.Time, func(string) string) (sourcepool.Source, error) {
				referenceBuilt = true
				return nil, nil
			},
			// The real build path attaches the token to the source; with no
			// token opened it can never run, so tokenCalls == 0 is the
			// zero-request claim.
			candidate: func(charttokens.Source) (sourcepool.Source, error) {
				t.Error("candidate was built after the pool refusal")
				return nil, nil
			},
		}
		err := gateRun(t.Context(), o, gateCalendar(t), hooks, gateNow, func(string) string { return "" }, io.Discard)
		if err == nil {
			t.Fatalf("%s on %s: expected refusal", pair[0], pair[1])
		}
		if !strings.Contains(err.Error(), "does not serve pool") {
			t.Fatalf("%s on %s refused for the wrong reason: %v", pair[0], pair[1], err)
		}
		if tokenCalls != 0 || referenceBuilt {
			t.Fatalf("%s on %s opened %d tokens and built the reference after refusal", pair[0], pair[1], tokenCalls)
		}
	}
}

func TestGateRunNeedsLiveSession(t *testing.T) {
	// Sunday: no KRX session.
	sunday := func() time.Time { return time.Date(2026, 11, 29, 12, 0, 0, 0, kst.Zone) }
	tokenCalls := 0
	err := gateRun(t.Context(), gateArgs(filepath.Join(t.TempDir(), "report.json")), gateCalendar(t),
		gateHooksFor(nil, nil, &tokenCalls), sunday, func(string) string { return "" }, io.Discard)
	if err == nil {
		t.Fatal("expected a non-trading-day refusal")
	}
	if tokenCalls != 0 {
		t.Fatal("a token was opened after the refusal")
	}
}

func TestGateUSPoolNeedsVenue(t *testing.T) {
	o := gateArgs(filepath.Join(t.TempDir(), "report.json"))
	o.source, o.pool = sourcepool.SourceToss, string(sourcepool.PoolUSRegular)
	tokenCalls := 0
	err := gateRun(t.Context(), o, gateCalendar(t), gateHooksFor(nil, nil, &tokenCalls),
		func() time.Time { return time.Date(2026, 11, 30, 11, 0, 0, 0, marketminute.Eastern) },
		func(string) string { return "" }, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "--venue") {
		t.Fatalf("expected a --venue error, got %v", err)
	}
	if tokenCalls != 0 {
		t.Fatal("a token was opened after the refusal")
	}
}

func TestGateCommandRejectsUnknownSubcommandShape(t *testing.T) {
	var stderr strings.Builder
	if _, err := parseGate([]string{"--source", "KIWOOM", "--pool", "krx_regular"}, &stderr); err == nil {
		t.Fatal("expected missing-flag refusal")
	}
	if _, err := parseGate([]string{"--source", "KIWOOM", "--pool", "krx_regular", "--symbols", "005930", "--calendar", "c", "--out", "o", "extra"}, &stderr); err == nil {
		t.Fatal("expected positional-argument refusal")
	}
	fmt.Fprint(io.Discard, stderr.String())
}

// The pool check takes KIWOOM's pools from the real source, not a fixture.
func TestGateKiwoomDeclaresKRXRegularAndNXTFromTheRealSource(t *testing.T) {
	pools, _, err := gateCandidate(gateArgs(""), gateCalendar(t), gateNow, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	want := []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolNXT}
	if len(pools) != len(want) || pools[0] != want[0] || pools[1] != want[1] {
		t.Fatalf("KIWOOM pools = %v, want %v", pools, want)
	}
}

// (KIWOOM, nxt) is admitted only by a passed gate entry backed by a passing
// report. The report is written by the gate command on the real pools.
func TestGateAcceptsKiwoomNXTOnlyThroughAPassedReport(t *testing.T) {
	pools, _, err := gateCandidate(gateArgs(""), gateCalendar(t), gateNow, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	reference := &gateFixtureSource{name: sourcepool.SourceKIS, host: sourcepool.HostLive, pools: sourcepool.Pools(),
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKIS, item, nil)}
		}}
	candidate := &gateFixtureSource{name: sourcepool.SourceKiwoom, host: sourcepool.HostLive, pools: pools,
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKiwoom, item, nil)}
		}}
	out := filepath.Join(t.TempDir(), "report.json")
	o := gateArgs(out)
	o.pool = string(sourcepool.PoolNXT)
	if err := gateRun(t.Context(), o, gateCalendar(t), gateHooksFor(reference, candidate, nil), gateNow, func(string) string { return "" }, io.Discard); err != nil {
		t.Fatal(err)
	}
	report, err := sourcepool.ReadReport(out)
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != sourcepool.VerdictPass || report.Source != sourcepool.SourceKiwoom || report.Pool != sourcepool.PoolNXT || report.Host != sourcepool.HostLive {
		t.Fatalf("report: %+v", report)
	}
	passed, err := sourcepool.NewGate([]sourcepool.GateEntry{
		{Source: sourcepool.SourceKiwoom, Pool: sourcepool.PoolNXT, State: sourcepool.GatePassed, Report: out},
	}, []sourcepool.Source{reference, candidate}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !passed.Admitted(candidate, sourcepool.PoolNXT) {
		t.Fatal("gate did not admit KIWOOM on nxt with a passed report")
	}
	if passed.Admitted(candidate, sourcepool.PoolKRXRegular) {
		t.Fatal("an nxt report admitted KIWOOM on krx_regular")
	}
	unverified, err := sourcepool.NewGate([]sourcepool.GateEntry{
		{Source: sourcepool.SourceKiwoom, Pool: sourcepool.PoolNXT, State: sourcepool.GateUnverified},
	}, []sourcepool.Source{reference, candidate}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if unverified.Admitted(candidate, sourcepool.PoolNXT) {
		t.Fatal("an unverified entry admitted KIWOOM on nxt")
	}
}

func TestGateRunUsesLiveNHCandidateHost(t *testing.T) {
	b := fakeBrokers(t, func(target string, _ int, body string) reply {
		if target != nhLiveKRChartURL {
			return reply{status: 599}
		}
		var request struct {
			Input map[string]string `json:"Input_0"`
		}
		if err := json.Unmarshal([]byte(body), &request); err != nil {
			t.Error(err)
		}
		if request.Input["market_cd"] != "KRX" || request.Input["view_main_yn"] != "Y" || request.Input["gubun"] != "5" {
			t.Errorf("live gate input %v", request.Input)
		}
		rows := make([]string, 0, sourcepool.DefaultMinOverlap)
		for index := range sourcepool.DefaultMinOverlap {
			minute := 9*60 + index
			rows = append(rows, fmt.Sprintf(`{"bsop_date":"20261130","hhmmss":"%02d%02d00","stck_oprc":"70000","stck_hgpr":"70100","stck_lwpr":"69900","stck_prpr":"%d","vol":"1000"}`,
				minute/60, minute%60, 70000+index))
		}
		return reply{body: `{"rsp_cd":"00000","Output_1":[` + strings.Join(rows, ",") + "]}"}
	})
	reference := &gateFixtureSource{name: sourcepool.SourceKIS, host: sourcepool.HostLive, pools: sourcepool.Pools(),
		fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
			return sourcepool.Result{Bars: gateBars(item.Symbol, sourcepool.SourceKIS, item, nil)[:sourcepool.DefaultMinOverlap]}
		}}
	hooks := gateHooks{
		openToken: func(string) (charttokens.Source, error) { return gateStaticToken{}, nil },
		reference: func(charttokens.Source, *marketminute.Calendar, func() time.Time, func(string) string) (sourcepool.Source, error) {
			return reference, nil
		},
	}
	o := gateArgs(filepath.Join(t.TempDir(), "report.json"))
	o.source, o.nhLive, o.nhTimeField = sourcepool.SourceNH, true, "hhmmss"
	var stdout strings.Builder
	if err := gateRun(t.Context(), o, gateCalendar(t), hooks, gateNow, func(string) string { return "" }, &stdout); err != nil {
		t.Fatal(err)
	}
	report, err := sourcepool.ReadReport(o.out)
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != sourcepool.VerdictPass || report.Host != sourcepool.HostLive || report.Source != sourcepool.SourceNH {
		t.Fatalf("report %+v, stdout %q", report, stdout.String())
	}
	if b.count(nhLiveKRChartURL) != 1 || b.count(nhChartURL) != 0 {
		t.Fatalf("live KR=%d mock=%d", b.count(nhLiveKRChartURL), b.count(nhChartURL))
	}
}

func TestGateFileUsesPassedLiveReferencesInTheRequestedPool(t *testing.T) {
	pool := sourcepool.PoolKRXRegular
	dir := t.TempDir()
	from := gateNow().Add(-3 * time.Hour)
	item := sourcepool.Item{Pool: pool, Venue: "KRX", Symbol: "005930", From: from, To: gateNow()}
	legacyBars := gateBars(item.Symbol, sourcepool.SourceKIS, item, nil)
	passed := func(name string, host sourcepool.Host) sourcepool.GateEntry {
		path := filepath.Join(dir, name+"-evidence.json")
		report := sourcepool.Compare(name, host, pool, legacyBars, legacyBars, 0)
		// Existing evidence predates the optional reference set field.
		report.ReferenceSet = nil
		if err := sourcepool.WriteReport(path, report); err != nil {
			t.Fatal(err)
		}
		return sourcepool.GateEntry{Source: name, Pool: pool, State: sourcepool.GatePassed, Report: path}
	}
	kiwoom := passed(sourcepool.SourceKiwoom, sourcepool.HostLive)
	kb := passed(sourcepool.SourceKB, sourcepool.HostLive)
	mockNH := passed(sourcepool.SourceNH, sourcepool.HostMock)
	fixture := func(name string, differ map[int]string) *gateFixtureSource {
		return &gateFixtureSource{name: name, host: sourcepool.HostLive, pools: []sourcepool.Pool{pool},
			fetch: func(_ context.Context, item sourcepool.Item) sourcepool.Result {
				if name == sourcepool.SourceKB && item.Class != "kosdaq" {
					t.Errorf("KB reference got class %q, want kosdaq", item.Class)
				}
				return sourcepool.Result{Bars: gateBars(item.Symbol, name, item, differ)}
			}}
	}
	for _, tc := range []struct {
		name, candidate string
		entries         []sourcepool.GateEntry
		wantOpened      []string
		wantRefs        []string
		wantDeviations  int
		wantError       string
	}{
		{
			name: "same pool live evidence only", candidate: sourcepool.SourceNH,
			entries: []sourcepool.GateEntry{
				kiwoom, kb, mockNH,
				{Source: sourcepool.SourceToss, Pool: sourcepool.PoolUSRegular, State: sourcepool.GatePassed},
				{Source: "UNVERIFIED", Pool: pool, State: sourcepool.GateUnverified},
			},
			wantOpened:     []string{sourcepool.SourceKIS, sourcepool.SourceNH, sourcepool.SourceKiwoom, sourcepool.SourceKB},
			wantRefs:       []string{sourcepool.SourceKIS, sourcepool.SourceKB, sourcepool.SourceKiwoom},
			wantDeviations: 1,
		},
		{
			name: "mock admission never votes", candidate: sourcepool.SourceKiwoom,
			entries:    []sourcepool.GateEntry{kiwoom, mockNH},
			wantOpened: []string{sourcepool.SourceKIS, sourcepool.SourceKiwoom},
			wantRefs:   []string{sourcepool.SourceKIS},
		},
		{
			name: "misbound evidence fails configuration", candidate: sourcepool.SourceNH,
			entries:   []sourcepool.GateEntry{{Source: sourcepool.SourceKB, Pool: pool, State: sourcepool.GatePassed, Report: kiwoom.Report}},
			wantError: "the report is for KIWOOM krx_regular",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, gateFile := filepath.Join(t.TempDir(), "report.json"), filepath.Join(t.TempDir(), "gate.json")
			data, err := json.Marshal(tc.entries)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(gateFile, data, 0o600); err != nil {
				t.Fatal(err)
			}
			o, err := parseGate([]string{"--source", tc.candidate, "--pool", string(pool), "--symbols", "005930",
				"--calendar", "fixture", "--out", out, "--gate-file", gateFile, "--kb-class", "kosdaq",
				"--nh-live", "--nh-minute-time-field", "hhmmss"}, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			var kisDiff map[int]string
			if tc.wantDeviations > 0 {
				kisDiff = map[int]string{3: "99999"}
			}
			hooks := gateHooksFor(fixture(sourcepool.SourceKIS, kisDiff), fixture(tc.candidate, nil), nil)
			var opened []string
			hooks.openToken = func(name string) (charttokens.Source, error) {
				opened = append(opened, name)
				return gateStaticToken{}, nil
			}
			hooks.passedReference = func(source sourcepool.Source) sourcepool.Source {
				return fixture(source.Name(), nil)
			}
			err = gateRun(t.Context(), o, gateCalendar(t), hooks, gateNow, func(key string) string {
				switch key {
				case "KB_CHART_IP_ADDR":
					return "127.0.0.1"
				case "KB_CHART_MAC_ADDR":
					return "00-00-00-00-00-00"
				}
				return ""
			}, io.Discard)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("error = %v, want %q", err, tc.wantError)
				}
				if _, err := os.Stat(out); !os.IsNotExist(err) {
					t.Fatalf("output after invalid evidence: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			report, err := sourcepool.ReadReport(out)
			if err != nil {
				t.Fatal(err)
			}
			if report.Verdict != sourcepool.VerdictPass || !slices.Equal(report.ReferenceSet, tc.wantRefs) ||
				len(report.KISDeviations) != tc.wantDeviations || !slices.Equal(opened, tc.wantOpened) {
				t.Fatalf("verdict=%s, reference set=%v, KIS deviations=%v, opened=%v", report.Verdict, report.ReferenceSet, report.KISDeviations, opened)
			}
			if tc.wantDeviations > 0 && report.KISDeviations[0].TimeUTC != from.Add(3*time.Minute).UTC().Format(time.RFC3339) {
				t.Fatalf("wrong KIS deviation: %v", report.KISDeviations)
			}
			admission, err := sourcepool.NewGate([]sourcepool.GateEntry{{Source: tc.candidate, Pool: pool, State: sourcepool.GatePassed, Report: out}},
				[]sourcepool.Source{fixture(tc.candidate, nil)}, nil)
			if err != nil || !admission.Admitted(fixture(tc.candidate, nil), pool) {
				t.Fatalf("report cannot back admission: %v", err)
			}
		})
	}
}
