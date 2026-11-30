package sourcepool

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

func TestCrossCheckRotatesAndDemotesAfterRepeatedMismatches(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor(SourceKIS)}
	good := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}, fetch: barsFor(SourceKiwoom)}
	bad := &fakeSource{name: SourceKB, pools: []Pool{PoolKRXRegular}, fetch: func(ctx context.Context, item Item) Result {
		result := barsFor(SourceKB)(ctx, item)
		result.Bars[0].Volume = "1"
		return result
	}}
	gate := admitAll(t, kis, good, bad)
	metrics := NewCrossMetrics()
	registry := prometheus.NewRegistry()
	registry.MustRegister(metrics.Collectors()...)
	checker := &CrossChecker{Gate: gate, Limiter: testLimiter(t, kis, good, bad), Sources: []Source{kis, good, bad}, Metrics: metrics, SampleSize: 2, DemoteAfter: 2, Sleep: noSleep}
	items := krxItems(5, day0, 3)

	var sampled []string
	for round := 0; round < 4; round++ {
		samples, err := checker.Check(context.Background(), PoolKRXRegular, items)
		if err != nil {
			t.Fatal(err)
		}
		for _, sample := range samples {
			sampled = append(sampled, sample.Item.Symbol+"/"+sample.Candidate)
		}
	}
	// The sample walks the item list and alternates candidates (KB sorts
	// before KIWOOM in neither list: candidates keep configured order).
	if !strings.HasPrefix(strings.Join(sampled, " "), "000001/KIWOOM 000002/KB 000003/KIWOOM 000004/KB") {
		t.Fatalf("sample order %v does not rotate items and candidates", sampled)
	}
	if gate.Admitted(bad, PoolKRXRegular) {
		t.Fatal("a source that kept mismatching was not demoted")
	}
	if !gate.Admitted(good, PoolKRXRegular) {
		t.Fatal("a matching source was demoted")
	}
	if metrics.Count(SourceKB, PoolKRXRegular, CrossMismatch) != 2 || metrics.Count(SourceKiwoom, PoolKRXRegular, CrossMismatch) != 0 {
		t.Fatalf("mismatch counts KB=%d Kiwoom=%d", metrics.Count(SourceKB, PoolKRXRegular, CrossMismatch), metrics.Count(SourceKiwoom, PoolKRXRegular, CrossMismatch))
	}
	if got := gathered(t, registry, "sourcepool_demotions_total", map[string]string{"source": SourceKB, "pool": string(PoolKRXRegular)}); got != 1 {
		t.Fatalf("demotion metric = %v, want 1", got)
	}
	if got := gathered(t, registry, "sourcepool_crosscheck_samples_total", map[string]string{"source": SourceKiwoom, "pool": string(PoolKRXRegular), "result": CrossMatch}); got < 2 {
		t.Fatalf("match metric = %v, want at least 2", got)
	}
}

func TestCrossCheckReadErrorsNeitherDemoteNorClearTheStreak(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor(SourceKIS)}
	calls := 0
	flaky := &fakeSource{name: SourceKB, pools: []Pool{PoolKRXRegular}, fetch: func(ctx context.Context, item Item) Result {
		calls++
		if calls%2 == 0 {
			return Result{StatusCode: 503, Err: errors.New("down")}
		}
		result := barsFor(SourceKB)(ctx, item)
		result.Bars[0].Close = "1"
		return result
	}}
	gate := admitAll(t, kis, flaky)
	checker := &CrossChecker{Gate: gate, Limiter: testLimiter(t, kis, flaky), Sources: []Source{kis, flaky}, Metrics: NewCrossMetrics(), SampleSize: 1, DemoteAfter: 2, Sleep: noSleep}
	items := krxItems(3, day0, 2)
	for round := 0; round < 2; round++ { // mismatch, error
		if _, err := checker.Check(context.Background(), PoolKRXRegular, items); err != nil {
			t.Fatal(err)
		}
	}
	if !gate.Admitted(flaky, PoolKRXRegular) {
		t.Fatal("a read error demoted the source")
	}
	if _, err := checker.Check(context.Background(), PoolKRXRegular, items); err != nil { // second mismatch
		t.Fatal(err)
	}
	if gate.Admitted(flaky, PoolKRXRegular) {
		t.Fatal("two mismatches around an error did not demote")
	}
}

func TestBuildBarsAppliesTheClosedBarAndWindowRules(t *testing.T) {
	calendar := testCalendar(t)
	item := Item{Pool: PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: day0, To: day0.Add(5 * time.Minute)}
	rows := []Row{
		{At: day0.Add(-time.Minute), Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}, // before the window
		{At: day0, Open: "+70000", High: "70100", Low: "69900", Close: "70000", Volume: "10"},
		{At: day0, Open: "70000", High: "70100", Low: "69900", Close: "70000", Volume: "10"}, // identical repeat
		{At: day0.Add(time.Minute), Open: " 70000", High: "70100 ", Low: "69900", Close: "70050", Volume: "0011"},
		{At: day0.Add(4 * time.Minute), Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}, // still forming
	}
	observedBefore := day0.Add(4*time.Minute + 30*time.Second)
	for index := range rows {
		rows[index].Open = strings.TrimSpace(rows[index].Open)
		rows[index].High = strings.TrimSpace(rows[index].High)
	}
	bars, err := BuildBars(rows, LabelStart, item, SourceKiwoom, observedBefore, calendar)
	if err != nil {
		t.Fatal(err)
	}
	if len(bars) != 2 {
		t.Fatalf("got %d bars, want 2: %+v", len(bars), bars)
	}
	if bars[1].Volume != "11" || bars[0].Open != "70000" || bars[0].Source != SourceKiwoom || bars[0].Value != nil {
		t.Fatalf("bars not normalised: %+v", bars)
	}
	if bars[0].SessionSegment != marketminute.SegmentKRXRegular {
		t.Fatalf("segment %q", bars[0].SessionSegment)
	}

	ended, err := BuildBars([]Row{{At: day0.Add(time.Minute), Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}}, LabelEnd, item, SourceToss, observedBefore, calendar)
	if err != nil || len(ended) != 1 || !ended[0].TimeUTC.Equal(day0) {
		t.Fatalf("an end-labelled row did not become the bar starting a minute earlier: %+v %v", ended, err)
	}

	conflicting := []Row{{At: day0, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}, {At: day0, Open: "1", High: "1", Low: "1", Close: "2", Volume: "1"}}
	if _, err := BuildBars(conflicting, LabelStart, item, SourceKB, observedBefore, calendar); !errors.Is(err, ErrMalformed) {
		t.Fatalf("conflicting rows: err = %v, want ErrMalformed", err)
	}
	negative := []Row{{At: day0, Open: "-1", High: "1", Low: "1", Close: "1", Volume: "1"}}
	if _, err := BuildBars(negative, LabelStart, item, SourceKB, observedBefore, calendar); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a negative price: err = %v, want ErrMalformed", err)
	}
}

func TestConfigIsOffByDefaultAndNeedsKIS(t *testing.T) {
	if err := (Config{}).Validate(); err != nil {
		t.Fatalf("the zero config is refused: %v", err)
	}
	if len((Config{}).Sources()) != 0 {
		t.Fatal("the zero config switches a source on")
	}
	if err := (Config{Enabled: true, Kiwoom: true}).Validate(); !errors.Is(err, ErrConfig) {
		t.Fatalf("a pool without KIS: err = %v", err)
	}
	if err := (Config{Enabled: true, KIS: true, Gate: []GateEntry{{Source: SourceKB, Pool: PoolKRXRegular, State: GatePassed}}}).Validate(); !errors.Is(err, ErrConfig) {
		t.Fatalf("a gate entry for a switched-off source: err = %v", err)
	}
	if err := (Config{Enabled: true, KIS: true, SlowAfter: "soon"}).Validate(); !errors.Is(err, ErrConfig) {
		t.Fatalf("a bad duration: err = %v", err)
	}
}

func TestEquivalenceRunProducesTheReportTheGateReads(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor(SourceKIS)}
	kiwoom := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}, fetch: barsFor(SourceKiwoom)}
	run := &Equivalence{Reference: kis, Candidate: kiwoom, Limiter: testLimiter(t, kis, kiwoom), Sleep: noSleep, Now: func() time.Time { return day0 }}
	report, err := run.Run(context.Background(), PoolKRXRegular, krxItems(3, day0, 30))
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != VerdictPass || report.Overlap != 90 || !report.GeneratedAt.Equal(day0) {
		t.Fatalf("report = %+v", report)
	}
	gate, err := NewGate([]GateEntry{{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: "r"}}, []Source{kis, kiwoom}, reportsFrom(map[string]Report{"r": report}))
	if err != nil || !gate.Admitted(kiwoom, PoolKRXRegular) {
		t.Fatalf("the gate did not accept the run's report: %v", err)
	}

	broken := &fakeSource{name: SourceKB, pools: []Pool{PoolKRXRegular}, fetch: func(ctx context.Context, item Item) Result {
		if item.Symbol == "000002" {
			return Result{StatusCode: 500, Err: errors.New("down")}
		}
		return barsFor(SourceKB)(ctx, item)
	}}
	run = &Equivalence{Reference: kis, Candidate: broken, Limiter: testLimiter(t, kis, broken), Sleep: noSleep}
	report, err = run.Run(context.Background(), PoolKRXRegular, krxItems(4, day0, 30))
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != VerdictFail || len(report.FetchErrors) != 1 {
		t.Fatalf("a run with a failed read: %+v", report)
	}
	if _, err := (&Equivalence{Reference: kiwoom, Candidate: kis, Limiter: run.Limiter}).Run(context.Background(), PoolKRXRegular, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("a non-KIS reference: err = %v", err)
	}
}

// gathered reads one counter value from a registry.
func gathered(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
	metrics:
		for _, metric := range family.GetMetric() {
			for _, pair := range metric.GetLabel() {
				if labels[pair.GetName()] != pair.GetValue() {
					continue metrics
				}
			}
			return metric.GetCounter().GetValue()
		}
	}
	return 0
}

func TestConfigDecodesFromTOML(t *testing.T) {
	var wrapper struct {
		SourcePool Config `toml:"source_pool"`
	}
	raw := `
[source_pool]
enabled = true
kis = true
kiwoom = true
slow_after = "15s"

[[source_pool.gate]]
source = "KIWOOM"
pool = "krx_regular"
state = "passed"
report = "/var/lib/fillwire/sourcepool/KIWOOM-krx_regular.json"
`
	if err := toml.Unmarshal([]byte(raw), &wrapper); err != nil {
		t.Fatal(err)
	}
	config := wrapper.SourcePool
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(config.Gate) != 1 || config.Gate[0].Pool != PoolKRXRegular || config.Gate[0].State != GatePassed || config.KB {
		t.Fatalf("decoded %+v", config)
	}
}

func TestCrossCheckEmptyCandidateIsAMismatchAndEmptyWindowIsNoOverlap(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor(SourceKIS)}
	empty := &fakeSource{name: SourceKB, pools: []Pool{PoolKRXRegular}, fetch: func(context.Context, Item) Result { return Result{StatusCode: 200} }}
	gate := admitAll(t, kis, empty)
	metrics := NewCrossMetrics()
	checker := &CrossChecker{Gate: gate, Limiter: testLimiter(t, kis, empty), Sources: []Source{kis, empty}, Metrics: metrics, SampleSize: 1, DemoteAfter: 2, Sleep: noSleep}
	items := krxItems(2, day0, 2)
	for range 2 {
		if _, err := checker.Check(context.Background(), PoolKRXRegular, items); err != nil {
			t.Fatal(err)
		}
	}
	if gate.Admitted(empty, PoolKRXRegular) {
		t.Fatal("a candidate that returns nothing was never demoted")
	}

	quietKIS := &fakeSource{name: SourceKIS, pools: Pools(), fetch: func(context.Context, Item) Result { return Result{StatusCode: 200} }}
	gate = admitAll(t, quietKIS, empty)
	checker = &CrossChecker{Gate: gate, Limiter: testLimiter(t, quietKIS, empty), Sources: []Source{quietKIS, empty}, Metrics: metrics, SampleSize: 1, DemoteAfter: 1, Sleep: noSleep}
	samples, err := checker.Check(context.Background(), PoolKRXRegular, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 1 || samples[0].Result != CrossNoOverlap || !gate.Admitted(empty, PoolKRXRegular) {
		t.Fatalf("an empty window: %+v", samples)
	}
}
