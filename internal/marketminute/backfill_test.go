package marketminute

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type recoveryReader struct {
	scriptedReader
	page func(Target, string) FetchResult
}

func (r *recoveryReader) FetchDomesticMinutePage(ctx context.Context, target Target, at time.Time, admit func(context.Context) error) FetchResult {
	if err := admit(ctx); err != nil {
		return FetchResult{Err: err}
	}
	return r.page(target, at.In(kst.Zone).Format("20060102150405"))
}

func (r *recoveryReader) FetchOverseasPage(ctx context.Context, target Target, key string, admit func(context.Context) error) FetchResult {
	if err := admit(ctx); err != nil {
		return FetchResult{Err: err}
	}
	return r.page(target, key)
}

type recoveryOutput struct {
	recordSink
	recovered []Bar
	err       error
}

func (s *recoveryOutput) WriteBackfill(_ context.Context, bars, _ []Bar) error {
	s.recovered = append([]Bar(nil), bars...)
	return s.err
}

func recoveryBar(at, value string) FrameRow {
	return FrameRow{
		DateTime: "2026-12-16 " + at,
		Open:     new("100"), High: new("101"), Low: new("99"), Close: new("100"),
		Volume: new("10"), Value: &value,
	}
}

func refreshBackfill(t *testing.T, p *Poller, targets []Target, symbols ...string) {
	t.Helper()
	if err := p.SetTargetPlan(targets, nil, symbols); err != nil {
		t.Fatal(err)
	}
}

func runRecovery(t *testing.T, p *Poller) Report {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	report, err := p.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func TestBackfillRewalksFromNewestPageAfterReadOrWriteFailure(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, kst.Zone)}
	target := Target{"kr", "005930", "KRX"}
	reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
		target.Symbol: {Rows: []FrameRow{recoveryBar("09:58", "900")}},
	}}}
	var cursors []string
	reader.page = func(_ Target, cursor string) FetchResult {
		cursors = append(cursors, cursor)
		if strings.HasSuffix(cursor, "095800") {
			return FetchResult{Rows: []FrameRow{recoveryBar("09:58", "901"), recoveryBar("09:30", "15")}}
		}
		if len(cursors) == 2 {
			return FetchResult{Err: errors.New("fixture read failure")}
		}
		return FetchResult{Rows: []FrameRow{recoveryBar("09:30", "16"), recoveryBar("09:29", "5"), recoveryBar("09:00", "10")}}
	}
	output := &recoveryOutput{err: errors.New("fixture write failure")}
	p := newTestPoller(t, reader, output, clock, nil, 1)
	refreshBackfill(t, p, nil)
	refreshBackfill(t, p, []Target{target})
	first := runRecovery(t, p)
	if first.BackfillIncomplete != 1 || first.BackfillWriteFailed != 0 || len(output.recovered) != 0 || len(output.bars) != 1 {
		t.Fatalf("page failure must keep live tail and leave recovery queued: %+v", first)
	}
	clock.advance(time.Minute)
	second := runRecovery(t, p)
	if second.BackfillIncomplete != 1 || second.BackfillWriteFailed != 1 || second.BackfillCompleted != 0 {
		t.Fatalf("unacknowledged recovery = %+v", second)
	}
	output.err = nil
	third := runRecovery(t, p)
	if third.BackfillIncomplete != 0 || third.BackfillCompleted != 1 {
		t.Fatalf("recovery = %+v", third)
	}
	want := []string{"20261216095800", "20261216093000", "20261216095800", "20261216093000", "20261216095800", "20261216093000"}
	if !reflect.DeepEqual(want, cursors) {
		t.Fatalf("walk did not restart from live page: %v", cursors)
	}
	bars := output.recovered
	if len(bars) != 4 || bars[0].Value == nil || *bars[0].Value != "10" ||
		bars[1].Value != nil || bars[2].Value == nil || *bars[2].Value != "10" || bars[3].Value != nil {
		t.Fatalf("overlap precedence or KR adjacency: %+v", bars)
	}
	refreshBackfill(t, p, []Target{target}, target.Symbol)
	if report := runRecovery(t, p); report.BackfillIncomplete != 0 || report.BackfillCompleted != 0 || len(cursors) != 6 {
		t.Fatalf("completed entry queued again: %+v, pages=%v", report, cursors)
	}
}

func TestBackfillDropsRemovedVenueAndEntriesFromPreviousSession(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, kst.Zone)}
	ntx, krx := Target{"kr", "005930", "NTX"}, Target{"kr", "005930", "KRX"}
	var calls []Target
	reader := &recoveryReader{page: func(target Target, _ string) FetchResult {
		calls = append(calls, target)
		return FetchResult{Err: errors.New("fixture read failure")}
	}}
	p := newTestPoller(t, reader, &recordSink{}, clock, nil, 1)
	refreshBackfill(t, p, []Target{ntx, krx}, krx.Symbol)
	refreshBackfill(t, p, []Target{krx})
	if report := runRecovery(t, p); report.BackfillIncomplete != 1 || !reflect.DeepEqual(calls, []Target{krx}) {
		t.Fatalf("stale eligibility should drop NTX: %+v, %v", report, calls)
	}
	clock.advance(24 * time.Hour)
	if report := runRecovery(t, p); report.BackfillIncomplete != 0 || len(calls) != 1 {
		t.Fatalf("old date survived: %+v, %v", report, calls)
	}
	refreshBackfill(t, p, []Target{krx}, krx.Symbol)
	if report := runRecovery(t, p); report.BackfillIncomplete != 1 || len(calls) != 2 {
		t.Fatalf("new date's explicit promotion was lost: %+v, %v", report, calls)
	}
}

func TestBackfillCapsPagesAndRotatesPerMarket(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 5, 0, 0, 0, Eastern)}
	targets := []Target{{"kr", "KR1", "KRX"}, {"kr", "KR2", "NTX"}, {"us", "US1", "NASD"}, {"us", "US2", "NYSE"}, {"us", "US3", "AMEX"}}
	counts := map[string]int{}
	results := make(map[string]FetchResult)
	for _, target := range targets {
		results[target.Symbol] = FetchResult{HasMore: true}
	}
	reader := &recoveryReader{scriptedReader: scriptedReader{results: results}, page: func(target Target, cursor string) FetchResult {
		counts[target.Symbol]++
		at, err := time.Parse("20060102150405", cursor)
		if err != nil {
			t.Fatal(err)
		}
		// Every page moves, but the floor is farther away than the cap.
		return FetchResult{HasMore: true, Rows: []FrameRow{recoveryBar(at.Add(-time.Minute).Format("15:04"), "10")}}
	}}
	p := newTestPoller(t, reader, &recordSink{}, clock, nil, 1)
	refreshBackfill(t, p, nil)
	refreshBackfill(t, p, targets)
	first := runRecovery(t, p)
	if first.BackfillIncomplete != 5 || !reflect.DeepEqual(counts, map[string]int{"KR1": 26, "US1": 8, "US2": 8}) {
		t.Fatalf("first poll caps: %+v, %v", first, counts)
	}
	next := runRecovery(t, p)
	if next.BackfillIncomplete != 5 || !reflect.DeepEqual(counts, map[string]int{"KR1": 26, "KR2": 26, "US1": 16, "US2": 8, "US3": 8}) {
		t.Fatalf("queue rotation: %+v, %v", next, counts)
	}
}

func TestBackfillFloorFromLiveAndNoMoreHistory(t *testing.T) {
	for _, tc := range []struct {
		target   Target
		location *time.Location
		minute   string
	}{
		{Target{"kr", "005930", "NTX"}, kst.Zone, "08:00"},
		{Target{"us", "AAA", "NASD"}, Eastern, "04:00"},
		{Target{"us", "BBB", "NYSE"}, Eastern, "09:25"},
	} {
		t.Run(tc.target.Venue, func(t *testing.T) {
			clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, tc.location)}
			reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
				tc.target.Symbol: {HasMore: tc.minute != "09:25", Rows: []FrameRow{recoveryBar(tc.minute, "20")}},
			}}, page: func(Target, string) FetchResult {
				t.Fatal("unexpected continuation after live page reached its terminal condition")
				return FetchResult{}
			}}
			output := &recoveryOutput{err: errors.New("first durable write refused")}
			p := newTestPoller(t, reader, output, clock, nil, 1)
			refreshBackfill(t, p, []Target{tc.target}, tc.target.Symbol)
			if report := runRecovery(t, p); report.BackfillIncomplete != 1 || report.BackfillWriteFailed != 1 {
				t.Fatalf("live-seeded terminal walk needs acknowledgement: %+v", report)
			}
			output.err = nil
			if report := runRecovery(t, p); report.BackfillCompleted != 1 || report.BackfillIncomplete != 0 || len(output.recovered) != 1 {
				t.Fatalf("terminal walk on live page = %+v, output=%v", report, output.recovered)
			}
		})
	}
}

func TestBackfillWaitsForRateSlotAndUsesUSContinuation(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, Eastern)}
	target := Target{"us", "AAA", "NASD"}
	reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
		"AAA": {HasMore: true, Rows: []FrameRow{recoveryBar("09:59", "20"), recoveryBar("09:58", "21")}},
	}}}
	reader.page = func(_ Target, key string) FetchResult {
		if key != "20261216095700" {
			t.Fatalf("US KEYB = %s", key)
		}
		return FetchResult{Rows: []FrameRow{recoveryBar("09:58", "99"), recoveryBar("04:01", "10")}}
	}
	output := &recoveryOutput{}
	p := newTestPoller(t, reader, output, clock, nil, 1)
	p.config.Limiter = testLimiter(t, clock, ratebudget.Limit{Rate: 1, Burst: 1})
	p.config.Sleep = func(_ context.Context, d time.Duration) error {
		clock.advance(d)
		return nil
	}
	refreshBackfill(t, p, []Target{target}, target.Symbol)
	report := runRecovery(t, p)
	if report.BackfillCompleted != 1 || len(report.Refusals) == 0 || len(report.Errors) != 0 {
		t.Fatalf("refusal was not retried as admission: %+v", report)
	}
	bars := output.recovered
	if len(bars) != 2 || bars[1].Value == nil || *bars[1].Value != "21" {
		// The 09:59 row was still forming at the live observation.
		t.Fatalf("live page must win the US overlap: %+v", bars)
	}
}

func TestBackfillAdmissionDeadlineLeavesEntryPendingWithoutFailure(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, Eastern)}
	target := Target{"us", "AAA", "NASD"}
	reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
		"AAA": {HasMore: true, Rows: []FrameRow{recoveryBar("09:58", "20")}},
	}}, page: func(Target, string) FetchResult {
		t.Fatal("a request was sent without an available rate slot")
		return FetchResult{}
	}}
	p := newTestPoller(t, reader, &recordSink{}, clock, nil, 1)
	p.config.Limiter = testLimiter(t, clock, ratebudget.Limit{Rate: 0.1, Burst: 1})
	refreshBackfill(t, p, []Target{target}, target.Symbol)
	report := runRecovery(t, p)
	if report.BackfillIncomplete != 1 || len(report.Refusals) != 1 || len(report.Errors) != 0 || report.BackfillWriteFailed != 0 {
		t.Fatalf("admission deadline should defer the walk without a failure: %+v", report)
	}
}

func TestBackfillLiveSeedDoesNotWriteTurnoverAcrossGap(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, kst.Zone)}
	target := Target{"kr", "005930", "KRX"}
	reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
		target.Symbol: {Rows: []FrameRow{recoveryBar("09:00", "10"), recoveryBar("09:03", "80"), recoveryBar("09:04", "90")}},
	}}}
	output := &recoveryOutput{}
	p := newTestPoller(t, reader, output, clock, nil, 1)
	refreshBackfill(t, p, []Target{target}, target.Symbol)
	if report := runRecovery(t, p); report.BackfillCompleted != 1 {
		t.Fatalf("report = %+v", report)
	}
	if len(output.bars) != 3 || output.bars[1].Value != nil || output.bars[2].Value == nil || *output.bars[2].Value != "10" {
		t.Fatalf("gap turnover reached the live writer before backfill: %+v", output.bars)
	}
}

func TestBackfillFollowsUSContinuationHeaderToFloor(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, Eastern)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		at := ""
		if r.URL.Query().Get("KEYB") != "" && r.Header.Get("tr_cont") != "N" {
			http.Error(w, "missing continuation request header", http.StatusBadRequest)
			return
		}
		switch r.URL.Query().Get("KEYB") {
		case "":
			at = "095800"
			w.Header().Set("tr_cont", "M")
		case "20261216095700":
			at = "065000"
			w.Header().Set("tr_cont", "F")
		case "20261216064900":
			at = "040000"
		default:
			http.Error(w, "unexpected cursor", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"rt_cd":"0","output2":[{"xymd":"20261216","xhms":"` + at + `","open":"1","high":"2","low":"1","last":"1","evol":"10","eamt":"10"}]}`))
	}))
	defer server.Close()
	client := &Client{Host: server.URL, HTTP: server.Client(), AppKey: "fixture", AppSecret: "fixture",
		Token: func(context.Context) (string, error) { return "fixture", nil }}
	output := &recoveryOutput{}
	p := newTestPoller(t, client, output, clock, nil, 1)
	refreshBackfill(t, p, []Target{{"us", "AAA", "NASD"}}, "AAA")
	report := runRecovery(t, p)
	if report.BackfillCompleted != 1 || len(output.recovered) != 3 || output.recovered[0].TimeUTC.In(Eastern).Hour() != 4 {
		t.Fatalf("expected a complete frame through 04:00: %+v, %v", report, output.recovered)
	}
}

func TestBackfillDoesNotSuppressMatchingFirstLiveBar(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, Eastern)}
	older := recoveryBar("04:00", "10")
	reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
		"AAA": {HasMore: true, Rows: []FrameRow{recoveryBar("09:58", "20")}},
	}}, page: func(Target, string) FetchResult { return FetchResult{Rows: []FrameRow{older}} }}
	var appended recordSink
	p := newTestPoller(t, reader, &appended, clock, nil, 1)
	refreshBackfill(t, p, []Target{{"us", "AAA", "NASD"}}, "AAA")
	if report := runRecovery(t, p); report.BackfillCompleted != 1 || len(appended.bars) != 2 {
		t.Fatalf("first poll = %+v; rows %v", report, appended.bars)
	}
	reader.results["AAA"] = FetchResult{Rows: []FrameRow{older}}
	if report := runRecovery(t, p); report.Rows != 1 || len(appended.bars) != 3 {
		t.Fatalf("identical first live bar should reach the writer: %+v; rows %v", report, appended.bars)
	}
}

func TestBackfillDoesNotAppendBeforeDurableWriterAcknowledges(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 16, 10, 0, 0, 0, Eastern)}
	reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
		"AAA": {HasMore: true, Rows: []FrameRow{recoveryBar("09:58", "20")}},
	}}, page: func(Target, string) FetchResult { return FetchResult{Rows: []FrameRow{recoveryBar("04:00", "10")}} }}
	var appended recordSink
	durable := &recoveryOutput{err: errors.New("DB refused recovery")}
	p := newTestPoller(t, reader, MultiSink{&appended, durable}, clock, nil, 1)
	refreshBackfill(t, p, []Target{{"us", "AAA", "NASD"}}, "AAA")
	for range 2 {
		if report := runRecovery(t, p); report.BackfillWriteFailed != 1 || len(appended.bars) != 1 {
			t.Fatalf("failed recovery must only leave live output: %+v; rows %v", report, appended.bars)
		}
	}
	durable.err = nil
	if report := runRecovery(t, p); report.BackfillCompleted != 1 || len(appended.bars) != 2 {
		t.Fatalf("acknowledged recovery should append once: %+v; rows %v", report, appended.bars)
	}
}

func TestBackfillRecoversHeldEmptyAfterLivePageMoves(t *testing.T) {
	end := closingTestAt(t, "2026-12-22 10:01:00")
	clock := &testClock{now: end.Add(48 * time.Second)}
	target := Target{"kr", "005930", "KRX"}
	empty := krRow("2026-12-22 10:00", "0")
	reader := &recoveryReader{scriptedReader: scriptedReader{results: map[string]FetchResult{
		target.Symbol: {Rows: []FrameRow{empty}},
	}}}
	pageReads := 0
	reader.page = func(_ Target, cursor string) FetchResult {
		pageReads++
		if cursor != "20261222100000" {
			t.Fatalf("gap cursor = %s, want missing minute", cursor)
		}
		return FetchResult{Rows: []FrameRow{empty, krRow("2026-12-22 09:59", "11")}}
	}
	output := &recordSink{}
	p := newTestPoller(t, reader, output, clock, []Target{target}, 1)
	if report := runRecovery(t, p); report.HeldEmpty != 1 || report.Rows != 0 {
		t.Fatalf("first poll = %+v", report)
	}
	reader.results[target.Symbol] = FetchResult{}
	clock.now = end.Add(599 * time.Second)
	if report := runRecovery(t, p); report.HeldEmptyPending != 1 || pageReads != 0 {
		t.Fatalf("young missing minute = %+v, reads %d", report, pageReads)
	}
	clock.now = end.Add(35 * time.Minute)
	if report := runRecovery(t, p); report.HeldEmptyPending != 0 || report.Rows != 1 || pageReads != 1 {
		t.Fatalf("mature missing minute = %+v, reads %d", report, pageReads)
	}
	if bar := output.bars[0]; bar.Volume != "0" || !bar.ReceivedAt.Equal(clock.now) || !bar.TimeUTC.Equal(end.Add(-time.Minute)) {
		t.Fatalf("recovered bar = %+v", bar)
	}
	if report := runRecovery(t, p); report.Rows != 0 || pageReads != 1 {
		t.Fatalf("recovered minute repeated: %+v, reads %d", report, pageReads)
	}
}
