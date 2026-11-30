package sourcepool

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func TestAssignIsProportionalContiguousAndDeterministic(t *testing.T) {
	items := krxItems(10, day0, 5)
	shards := Assign(items, []string{"A", "B", "C"}, map[string]float64{"A": 3, "B": 1, "C": 0})
	if len(shards["A"]) != 8 || len(shards["B"]) != 2 || len(shards["C"]) != 0 {
		t.Fatalf("shard sizes A=%d B=%d C=%d, want 8/2/0", len(shards["A"]), len(shards["B"]), len(shards["C"]))
	}
	if shards["A"][0].Symbol != "000001" || shards["B"][0].Symbol != "000009" {
		t.Fatalf("shards are not contiguous in input order: %v %v", shards["A"][0].Symbol, shards["B"][0].Symbol)
	}
	again := Assign(items, []string{"A", "B", "C"}, map[string]float64{"A": 3, "B": 1, "C": 0})
	if !reflect.DeepEqual(shards, again) {
		t.Fatal("Assign is not deterministic")
	}
	even := Assign(items[:9], []string{"A", "B", "C"}, nil)
	if len(even["A"]) != 3 || len(even["B"]) != 3 || len(even["C"]) != 3 {
		t.Fatalf("zero weights did not split evenly: %d/%d/%d", len(even["A"]), len(even["B"]), len(even["C"]))
	}
}

func TestWeightFollowsTheRemainingBudget(t *testing.T) {
	a := &fakeSource{name: "A", pools: Pools()}
	limiter := testLimiter(t, a)
	key, _ := a.Key(Item{})
	full := Weight(limiter, key, time.Second)
	for range 500 {
		if err := limiter.Acquire(key); err != nil {
			t.Fatal(err)
		}
	}
	if spent := Weight(limiter, key, time.Second); spent >= full {
		t.Fatalf("weight after spending %v, before %v", spent, full)
	}
	limiter.Observe(key, ratebudget.Outcome{StatusCode: 429, RetryAfter: time.Minute})
	if closed := Weight(limiter, key, time.Second); closed != 0 {
		t.Fatalf("a closed endpoint weighs %v, want 0", closed)
	}
}

func TestSplitDaysCutsAtLocalMidnight(t *testing.T) {
	template := Item{Pool: PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: day0, To: day0.Add(50 * time.Hour)}
	items := SplitDays(template, kst.Zone)
	if len(items) != 3 {
		t.Fatalf("got %d items, want 3", len(items))
	}
	if !items[0].From.Equal(day0) || !items[2].To.Equal(template.To) || !items[0].To.Equal(items[1].From) {
		t.Fatalf("days do not tile the window: %+v", items)
	}
	if local := items[1].From.In(kst.Zone); local.Hour() != 0 || local.Minute() != 0 {
		t.Fatalf("second day starts at %s KST, want midnight", local)
	}
}

func newRunner(t *testing.T, gate *Gate, sink *memorySink, sources ...Source) *Runner {
	return &Runner{Gate: gate, Limiter: testLimiter(t, sources...), Sources: sources, Sink: sink, Sleep: noSleep, SlowAfter: 200 * time.Millisecond}
}

func admitAll(t *testing.T, sources ...Source) *Gate {
	t.Helper()
	reports := map[string]Report{}
	var entries []GateEntry
	for _, source := range sources {
		if source.Name() == ReferenceSource {
			continue
		}
		for _, pool := range source.Pools() {
			path := source.Name() + string(pool)
			reports[path] = passingReport(source.Name(), source.Host(), pool)
			entries = append(entries, GateEntry{Source: source.Name(), Pool: pool, State: GatePassed, Report: path})
		}
	}
	gate, err := NewGate(entries, sources, reportsFrom(reports))
	if err != nil {
		t.Fatal(err)
	}
	return gate
}

func TestRunnerShardsAcrossAdmittedSourcesAndLabelsEveryBar(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor("whatever")}
	kiwoom := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}, fetch: barsFor("")}
	nh := &fakeSource{name: SourceNH, host: HostMock, pools: []Pool{PoolKRXRegular}, fetch: barsFor(SourceNH)}
	// NH is not admitted: it must not be asked.
	reports := map[string]Report{"k": passingReport(SourceKiwoom, HostLive, PoolKRXRegular)}
	gate, err := NewGate([]GateEntry{{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: "k"}}, []Source{kis, kiwoom, nh}, reportsFrom(reports))
	if err != nil {
		t.Fatal(err)
	}
	sink := &memorySink{}
	runner := newRunner(t, gate, sink, kis, kiwoom, nh)
	items := krxItems(8, day0, 5)
	report, err := runner.Run(context.Background(), PoolKRXRegular, items)
	if err != nil {
		t.Fatal(err)
	}
	if len(nh.askedSymbols()) != 0 {
		t.Fatalf("an unadmitted source was asked for %v", nh.askedSymbols())
	}
	if len(kis.askedSymbols()) == 0 || len(kiwoom.askedSymbols()) == 0 {
		t.Fatalf("work was not shared: KIS %v, Kiwoom %v", kis.askedSymbols(), kiwoom.askedSymbols())
	}
	if len(kis.askedSymbols())+len(kiwoom.askedSymbols()) != len(items) {
		t.Fatal("an item was read twice")
	}
	if len(sink.bars) != 8*5 || report.Delivered[SourceKIS]+report.Delivered[SourceKiwoom] != 8 {
		t.Fatalf("delivered %d bars, report %+v", len(sink.bars), report)
	}
	kisAsked := map[string]bool{}
	for _, symbol := range kis.askedSymbols() {
		kisAsked[symbol] = true
	}
	for _, bar := range sink.bars {
		want := SourceKiwoom
		if kisAsked[bar.Symbol] {
			want = SourceKIS
		}
		if bar.Source != want {
			t.Fatalf("bar of %s says source %q, it came from %s", bar.Symbol, bar.Source, want)
		}
	}
	for index := 1; index < len(sink.bars); index++ {
		if sink.bars[index].Symbol < sink.bars[index-1].Symbol {
			t.Fatal("bars were not written in item order")
		}
	}
}

func TestRunnerMovesAFailedSourcesShard(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor("")}
	kb := &fakeSource{name: SourceKB, pools: []Pool{PoolKRXRegular}, fetch: func(context.Context, Item) Result {
		return Result{StatusCode: 503, Err: errors.New("upstream down")}
	}}
	sink := &memorySink{}
	runner := newRunner(t, admitAll(t, kis, kb), sink, kis, kb)
	items := krxItems(6, day0, 3)
	report, err := runner.Run(context.Background(), PoolKRXRegular, items)
	if err != nil {
		t.Fatal(err)
	}
	if report.Removed[SourceKB] != FailError || report.Reassigned == 0 {
		t.Fatalf("report = %+v, want KB removed and its items reassigned", report)
	}
	if len(kb.askedSymbols()) != 1 {
		t.Fatalf("KB was asked %v; a failed source must stop at its first failure", kb.askedSymbols())
	}
	if report.Delivered[SourceKIS] != 6 || len(sink.bars) != 18 || len(report.Unserved) != 0 {
		t.Fatalf("report = %+v, bars %d; KIS should serve all six items", report, len(sink.bars))
	}
	for _, bar := range sink.bars {
		if bar.Source != SourceKIS {
			t.Fatalf("bar from %q, want KIS", bar.Source)
		}
	}
}

func TestRunnerDropsASlowSourcesLateAnswer(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor("")}
	release := make(chan struct{})
	slow := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}, fetch: func(_ context.Context, item Item) Result {
		<-release // ignores its context, then answers anyway
		return barsFor(SourceKiwoom)(context.Background(), item)
	}}
	sink := &memorySink{}
	runner := newRunner(t, admitAll(t, kis, slow), sink, kis, slow)
	runner.SlowAfter = 30 * time.Millisecond
	report, err := runner.Run(context.Background(), PoolKRXRegular, krxItems(4, day0, 2))
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	if report.Removed[SourceKiwoom] != FailSlow {
		t.Fatalf("report = %+v, want Kiwoom removed as slow", report)
	}
	time.Sleep(20 * time.Millisecond) // let the late answer arrive
	seen := map[string]int{}
	for _, bar := range sink.bars {
		if bar.Source != SourceKIS {
			t.Fatalf("a late answer from %s was written", bar.Source)
		}
		seen[bar.Symbol+bar.TimeUTC.String()]++
	}
	for key, count := range seen {
		if count != 1 {
			t.Fatalf("minute %s written %d times", key, count)
		}
	}
	if len(sink.bars) != 8 {
		t.Fatalf("wrote %d bars, want 8", len(sink.bars))
	}
}

func TestRunnerReportsItemsNoSourceCouldServe(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: func(context.Context, Item) Result {
		return Result{StatusCode: 500, Err: errors.New("down")}
	}}
	runner := newRunner(t, admitAll(t, kis), &memorySink{}, kis)
	report, err := runner.Run(context.Background(), PoolKRXRegular, krxItems(3, day0, 2))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Unserved) != 3 {
		t.Fatalf("report = %+v, want three unserved items", report)
	}
}

func TestRunnerRefusesWrongPoolAndNoSource(t *testing.T) {
	toss := &fakeSource{name: SourceToss, pools: []Pool{PoolUSRegular}, fetch: barsFor("")}
	runner := newRunner(t, admitAll(t, toss), &memorySink{}, toss)
	if _, err := runner.Run(context.Background(), PoolKRXRegular, krxItems(1, day0, 2)); !errors.Is(err, ErrNoSource) {
		t.Fatalf("Run err = %v, want ErrNoSource", err)
	}
	items := krxItems(1, day0, 2)
	items[0].Venue = "NTX"
	if _, err := runner.Run(context.Background(), PoolKRXRegular, items); !errors.Is(err, ErrConfig) {
		t.Fatalf("Run with an NTX item in the KRX pool: err = %v, want ErrConfig", err)
	}
}

func TestRunnerRefusesBarsOutsideTheItem(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: func(_ context.Context, item Item) Result {
		return Result{Bars: minuteBars("000660", SourceKIS, item.From, 1)}
	}}
	runner := newRunner(t, admitAll(t, kis), &memorySink{}, kis)
	report, err := runner.Run(context.Background(), PoolKRXRegular, krxItems(1, day0, 2))
	if err != nil {
		t.Fatal(err)
	}
	if report.Removed[SourceKIS] != FailWrongBars {
		t.Fatalf("report = %+v, want KIS removed for wrong bars", report)
	}
}

func TestRunnerMovesItemsASourceCouldNotCover(t *testing.T) {
	// KIS reads today's trailing page only: a past window comes back short
	// and must move to a source that covers it, not count as delivered.
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: func(context.Context, Item) Result {
		return Result{StatusCode: 200, Incomplete: true}
	}}
	kiwoom := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}, fetch: barsFor("")}
	sink := &memorySink{}
	runner := newRunner(t, admitAll(t, kis, kiwoom), sink, kis, kiwoom)
	yesterday := day0.Add(-24 * time.Hour)
	report, err := runner.Run(context.Background(), PoolKRXRegular, krxItems(6, yesterday, 4))
	if err != nil {
		t.Fatal(err)
	}
	if report.Removed[SourceKIS] != FailIncomplete || report.Delivered[SourceKiwoom] != 6 || len(sink.bars) != 24 || report.Delivered[SourceKIS] != 0 {
		t.Fatalf("report = %+v, bars %d", report, len(sink.bars))
	}
}

func TestOnlyALiveKISReferenceIsAdmitted(t *testing.T) {
	paper := &fakeSource{name: SourceKIS, host: HostMock, pools: Pools(), fetch: barsFor("")}
	kiwoom := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}, fetch: barsFor("")}
	gate := admitAll(t, paper, kiwoom)
	if gate.Admitted(paper, PoolKRXRegular) {
		t.Fatal("a paper-host KIS reference was admitted")
	}
	run := &Equivalence{Reference: paper, Candidate: kiwoom, Limiter: testLimiter(t, paper, kiwoom), Sleep: noSleep}
	if _, err := run.Run(context.Background(), PoolKRXRegular, krxItems(1, day0, 2)); !errors.Is(err, ErrConfig) {
		t.Fatalf("an equivalence run against paper KIS: err = %v", err)
	}
}
