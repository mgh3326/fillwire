package minutebackfill

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/nhchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/tosschart"
)

type memoryStore struct {
	mu       sync.Mutex
	attempts []Manifest
}

type fixedPiReader struct {
	times []time.Time
	jobs  []Job
}

func (p *fixedPiReader) Times(_ context.Context, job Job) ([]time.Time, error) {
	p.jobs = append(p.jobs, job)
	return p.times, nil
}

func (s *memoryStore) Done(_ context.Context, job Job) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.attempts {
		if m.Job == job && (m.Status == "ok" || m.Status == "empty") {
			return true, nil
		}
	}
	return false, nil
}

func (s *memoryStore) CrossChecks(context.Context) (map[SourceVenue]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	checked := make(map[SourceVenue]bool)
	for _, m := range s.attempts {
		if m.ComparedWith != "" || m.CrossCheckedWith != "" {
			checked[SourceVenue{m.Source, m.Scope}] = m.CrossCheckedWith != ""
		}
	}
	return checked, nil
}

func (s *memoryStore) Save(_ context.Context, m Manifest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts = append(s.attempts, m)
	return nil
}

func fixtureBar(job Job, source string) marketminute.Bar {
	item, _ := job.item("")
	at := item.From.Add(9*time.Hour + time.Minute).UTC()
	segment := marketminute.SegmentKRXRegular
	if job.Venue == "NXT" {
		segment = marketminute.SegmentNXTOverlap
	}
	return marketminute.Bar{TimeUTC: at, SessionDate: marketminute.SessionDate(job.Market, at),
		SessionSegment: segment, Symbol: job.Symbol, Venue: item.Venue, Source: source,
		Open: "100", High: "103", Low: "99", Close: "102", Volume: "10"}
}

func testSource(name string, rate float64, scopes ...Scope) Source {
	evidence := make(map[Scope]Verification)
	for _, scope := range scopes {
		evidence[scope] = Verification{"fixture", "2026-01-01"}
	}
	return Source{Name: name, Rate: rate, TR: "fixture", Adjustment: "as_returned", Evidence: evidence}
}

func TestRoutingCrossCheckExclusionAndResume(t *testing.T) {
	krx, nxt, us := Scope{"kr", "KRX"}, Scope{"kr", "NXT"}, Scope{"us", "COMBINED"}
	kis := testSource("KIS", 4, krx, nxt)
	nh := testSource("NH", 1, krx, nxt)
	unverified := testSource("KB", 1, krx)
	unverified.Evidence[krx] = Verification{}
	toss := testSource("TOSS", 2, us)
	day1, day2 := "2026-11-30", "2026-12-01"
	var mu sync.Mutex
	calls := make(map[SourceVenue]int)
	for _, s := range []*Source{&kis, &nh, &unverified, &toss} {
		s.read = func(_ context.Context, job Job) History {
			mu.Lock()
			calls[SourceVenue{s.Name, job.Scope}]++
			mu.Unlock()
			bar := fixtureBar(job, s.Name)
			if s.Name == "NH" && job.Scope == krx {
				bar.Close = "101"
			}
			if job.Symbol == "000002" {
				return History{End: "empty_page"}
			}
			return History{Bars: []marketminute.Bar{bar}, End: "session_start"}
		}
	}
	store := &memoryStore{}
	clock := &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}
	e := Environment{Calendar: testCalendar(t), Clock: clock}
	jobs := []Job{
		{krx, "005930", day1}, {krx, "005930", day2}, {krx, "000002", day2},
		{nxt, "005930", day1}, {nxt, "005930", day2},
		{us, "AAPL", day1},
	}
	opts := RunOptions{Jobs: jobs, Sources: []Source{kis, nh, unverified, toss}, Batch: "test-backfill", CrossCheck: 1}
	out, err := e.Run(t.Context(), store, opts)
	if err != nil || out.Completed != len(jobs) || out.Failed != 0 || out.Skipped != 0 || len(out.Excluded) != 1 {
		t.Fatalf("run: %+v / %v", out, err)
	}
	if calls[SourceVenue{"NH", krx}] != 1 || calls[SourceVenue{"NH", nxt}] != 2 ||
		calls[SourceVenue{"TOSS", us}] != 1 || calls[SourceVenue{"KB", krx}] != 0 {
		t.Fatalf("routing counts: %v", calls)
	}
	// One record per comparison: NH failed on KRX and passed on NXT.
	mismatch := store.attempts[0]
	if mismatch.Source != "NH" || mismatch.ComparedWith != "KIS" || mismatch.Venue != "KRX" ||
		mismatch.Status != "error" || len(store.attempts) != len(jobs)+2 {
		t.Fatalf("mismatch or manifest count: %+v, %d", mismatch, len(store.attempts))
	}
	out, err = e.Run(t.Context(), store, opts)
	if err != nil || out.Skipped != len(jobs) || out.Completed != 0 || len(store.attempts) != len(jobs)+2 {
		t.Fatalf("resume: %+v / %v, %d manifests", out, err, len(store.attempts))
	}

	// An error is retried on the next run, while a recorded mismatch excludes
	// the failing venue before any further sample.
	job := Job{krx, "000003", day2}
	store.attempts = append(store.attempts, Manifest{Job: job, Status: "error"})
	opts.Jobs = []Job{job}
	out, err = e.Run(t.Context(), store, opts)
	if err != nil || out.Completed != 1 || calls[SourceVenue{"NH", krx}] != 1 {
		t.Fatalf("error retry / restored exclusion: %+v / %v", out, err)
	}
}

func TestSourceWorkersOverlap(t *testing.T) {
	krx, us := Scope{"kr", "KRX"}, Scope{"us", "COMBINED"}
	kis, toss := testSource("KIS", 4, krx), testSource("TOSS", 2, us)
	started := make(chan string, 2)
	release := make(chan struct{})
	for _, s := range []*Source{&kis, &toss} {
		s.read = func(ctx context.Context, job Job) History {
			started <- s.Name
			select {
			case <-release:
				return History{Bars: []marketminute.Bar{fixtureBar(job, s.Name)}}
			case <-ctx.Done():
				return History{Err: ctx.Err()}
			}
		}
	}
	e := Environment{Calendar: testCalendar(t), AllowDaytime: true,
		Clock: &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		out, err := e.Run(ctx, &memoryStore{}, RunOptions{Jobs: []Job{
			{krx, "005930", "2026-11-30"}, {us, "AAPL", "2026-11-30"},
		}, Sources: []Source{kis, toss}, Batch: "fixture-backfill", CrossCheck: 1})
		if err == nil && out.Completed != 2 {
			err = errors.New("both workers must complete")
		}
		done <- err
	}()
	names := make(map[string]bool)
	for range 2 {
		select {
		case name := <-started:
			names[name] = true
		case <-ctx.Done():
			<-done
			t.Fatal("two broker jobs did not run concurrently")
		}
	}
	close(release)
	if err := <-done; err != nil || !names["KIS"] || !names["TOSS"] {
		t.Fatalf("worker run: %v, %v", names, err)
	}
}

func TestIndependentRateBudgetsAndDaytimeAtRequest(t *testing.T) {
	scope := Scope{"kr", "KRX"}
	clock := &fakeClock{at: time.Date(2026, 12, 14, 7, 59, 59, 500000000, kst.Zone)}
	e := Environment{Calendar: testCalendar(t), Clock: clock, Sleep: clock.Sleep}
	kis, nh := testSource("KIS", 1, scope), testSource("NH", 2, scope)
	var requests []time.Time
	for _, s := range []*Source{&kis, &nh} {
		s.read = func(ctx context.Context, _ Job) History {
			for range 2 {
				if err := sourcepool.AcquireRequest(ctx); err != nil {
					return History{Err: err}
				}
				requests = append(requests, clock.Now())
				sourcepool.ObserveRequest(ctx, sourcepool.Result{StatusCode: 200})
			}
			return History{}
		}
	}
	kr, err := e.reader(kis)
	if err != nil {
		t.Fatal(err)
	}
	nr, err := e.reader(nh)
	if err != nil {
		t.Fatal(err)
	}
	job := Job{scope, "005930", "2026-11-30"}
	h, calls := kr.fetch(t.Context(), job)
	if !errors.Is(h.Err, ErrDaytime) || calls != 1 {
		t.Fatalf("08:00 cutover: %v, calls %d", h.Err, calls)
	}
	h, calls = nr.fetch(t.Context(), job)
	if h.Err != nil || calls != 2 || len(requests) != 3 || requests[2].Sub(requests[1]) != 500*time.Millisecond {
		t.Fatalf("NH cap is independent: %v, calls %d, requests %v", h.Err, calls, requests)
	}
}

func TestTossProbeReportsRawDepthAndUSSegments(t *testing.T) {
	calendar := testCalendar(t)
	clock := &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}
	var sent string
	toss := &tosschart.Source{
		Enabled: true, Calendar: calendar, Clock: clock.Now,
		Token: func(context.Context) (string, error) { return "fixture", nil },
		HTTP: &http.Client{Transport: transport(func(request *http.Request) (*http.Response, error) {
			sent = request.URL.Query().Get("before")
			response := `{"result":{"candles":[
				{"timestamp":"2026-11-30T16:01:00-05:00","openPrice":"100","highPrice":"100","lowPrice":"100","closePrice":"100","volume":"1"},
				{"timestamp":"2026-11-30T09:31:00-05:00","openPrice":"100","highPrice":"100","lowPrice":"100","closePrice":"100","volume":"1"},
				{"timestamp":"2026-11-30T04:01:00-05:00","openPrice":"100","highPrice":"100","lowPrice":"100","closePrice":"100","volume":"1"},
				{"timestamp":"2026-11-27T09:31:00-05:00","openPrice":"100","highPrice":"100","lowPrice":"100","closePrice":"100","volume":"1"}
			],"nextBefore":null}}`
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(response))}, nil
		})},
	}
	scope := Scope{"us", "COMBINED"}
	source := Adapter(toss, 2, "TOSS_CANDLES_1M", "UNADJUSTED", "", map[Scope]Verification{scope: {}})
	e := Environment{Calendar: calendar, Clock: clock, Sleep: clock.Sleep}
	probe, err := e.Probe(t.Context(), source, []Job{{scope, "AAPL", "2026-11-30"}})
	if err != nil || len(probe) != 1 {
		t.Fatalf("probe: %+v / %v", probe, err)
	}
	m := probe[0]
	if m.Status != "ok" || m.Oldest != "2026-11-27" || m.Calls != 1 || m.OtherDate != 1 ||
		sent != "2026-12-01T01:00:00Z" ||
		!maps.Equal(m.Coverage(), map[string]int{"US_PRE": 1, "US_REGULAR": 1, "US_POST": 1}) {
		t.Fatalf("probe coverage: %+v, segments=%v, cursor=%q", m, m.Coverage(), sent)
	}
}

func TestRunSkipsOnlyCompleteDaysPresentInPi(t *testing.T) {
	job := Job{Scope{"crypto", "UPBIT"}, "KRW-BTC", "2026-11-30"}
	want, err := expectedSessionMinutes(nil, job)
	if err != nil || len(want) != 24*60 {
		t.Fatalf("expected crypto day: %d minutes, %v", len(want), err)
	}
	readCalls := 0
	source := testSource("UPBIT", 2, job.Scope)
	source.read = func(_ context.Context, job Job) History {
		readCalls++
		return History{Bars: []marketminute.Bar{fixtureBar(job, "UPBIT")}}
	}
	e := Environment{Calendar: testCalendar(t), Clock: &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, time.UTC)}}
	store, pi := &memoryStore{}, &fixedPiReader{times: want}
	options := RunOptions{Jobs: []Job{job}, Sources: []Source{source}, Batch: "fixture-backfill", CrossCheck: 1,
		SkipPresentInPi: true, Pi: pi}
	out, err := e.Run(t.Context(), store, options)
	if err != nil || out.Skipped != 1 || out.Completed != 0 || readCalls != 0 || len(pi.jobs) != 1 || len(store.attempts) != 1 {
		t.Fatalf("complete pi day: summary=%+v reads=%d pi=%d manifests=%+v err=%v", out, readCalls, len(pi.jobs), store.attempts, err)
	}
	if m := store.attempts[0]; m.Status != "skipped" || m.Reason != "present_in_pi" || m.Source != "PI" {
		t.Fatalf("pi skip manifest: %+v", m)
	}

	// One missing session minute makes the unit eligible for the normal fetch.
	store, pi = &memoryStore{}, &fixedPiReader{times: want[:len(want)-1]}
	options.Pi = pi
	out, err = e.Run(t.Context(), store, options)
	if err != nil || out.Completed != 1 || out.Skipped != 0 || readCalls != 1 || len(store.attempts) != 1 || store.attempts[0].Status != "ok" {
		t.Fatalf("partial pi day: summary=%+v reads=%d manifests=%+v err=%v", out, readCalls, store.attempts, err)
	}
}

func TestExpectedPiMinutesFollowSessionsAndCalendar(t *testing.T) {
	calendar := testCalendar(t)
	for _, tc := range []struct {
		job  Job
		want int
	}{
		{Job{Scope{"kr", "KRX"}, "005930", "2026-11-30"}, 630}, // regular plus after
		{Job{Scope{"kr", "NXT"}, "005930", "2026-11-30"}, 690},
		{Job{Scope{"us", "COMBINED"}, "AAPL", "2026-11-30"}, 960},
	} {
		got, err := expectedSessionMinutes(calendar, tc.job)
		if err != nil || len(got) != tc.want {
			t.Errorf("%s/%s expected minutes=%d, want %d: %v", tc.job.Market, tc.job.Venue, len(got), tc.want, err)
		}
	}
}

func TestExpectedPiMinutesUseConfiguredSessionBounds(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{
		"kr_sessions":{"2026-01-02":{"open":"10:00","close":"16:30"}},
		"us_early_close":{"2026-12-24":"13:00"}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	has := func(times []time.Time, wanted time.Time) bool {
		for _, at := range times {
			if at.Equal(wanted.UTC()) {
				return true
			}
		}
		return false
	}
	krJob := Job{Scope{"kr", "KRX"}, "005930", "2026-01-02"}
	kr, err := expectedSessionMinutes(calendar, krJob)
	if err != nil || len(kr) != 600 || !has(kr, time.Date(2026, 1, 2, 10, 0, 0, 0, kst.Zone)) ||
		has(kr, time.Date(2026, 1, 2, 9, 59, 0, 0, kst.Zone)) || !has(kr, time.Date(2026, 1, 2, 16, 29, 0, 0, kst.Zone)) {
		t.Errorf("KR custom regular window: %d minutes, %v", len(kr), err)
	}
	usJob := Job{Scope{"us", "COMBINED"}, "AAPL", "2026-12-24"}
	us, err := expectedSessionMinutes(calendar, usJob)
	if err != nil || len(us) != 780 || !has(us, time.Date(2026, 12, 24, 16, 59, 0, 0, marketminute.Eastern)) ||
		has(us, time.Date(2026, 12, 24, 17, 0, 0, 0, marketminute.Eastern)) {
		t.Errorf("US early-close window: %d minutes, %v", len(us), err)
	}
}

func TestExpectedPiMinutesHonorNewYearDelayedKRXOpen(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	job := Job{Scope{"kr", "KRX"}, "005930", "2027-01-01"}
	want, err := expectedSessionMinutes(calendar, job)
	if err != nil || len(want) != 570 || !want[0].Equal(time.Date(2027, 1, 1, 10, 0, 0, 0, kst.Zone).UTC()) {
		t.Fatalf("new-year delayed opening day: %d minutes, %v", len(want), err)
	}
}

func TestRunKeepsPiCompleteDaysForExplicitRecheck(t *testing.T) {
	krx := Scope{"kr", "KRX"}
	job := Job{Scope: krx, Symbol: "005930", Day: "2026-11-30"}
	kis, nh := testSource("KIS", 4, krx), testSource("NH", 1, krx)
	reads := map[string]int{}
	for _, source := range []*Source{&kis, &nh} {
		source.read = func(_ context.Context, job Job) History {
			reads[source.Name]++
			return History{Bars: []marketminute.Bar{fixtureBar(job, source.Name)}}
		}
	}
	want, err := expectedSessionMinutes(testCalendar(t), job)
	if err != nil {
		t.Fatal(err)
	}
	store := &memoryStore{}
	e := Environment{Calendar: testCalendar(t), Clock: &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}}
	out, err := e.Run(t.Context(), store, RunOptions{Jobs: []Job{job}, Sources: []Source{kis, nh}, Batch: "fixture-backfill",
		CrossCheck: 1, Recheck: []SourceVenue{{Source: "NH", Scope: krx}}, SkipPresentInPi: true,
		Pi: &fixedPiReader{times: want}})
	if err != nil || out.Skipped != 1 || len(out.Excluded) != 0 || reads["KIS"] != 1 || reads["NH"] != 1 || len(store.attempts) != 2 {
		t.Fatalf("explicit recheck for pi-complete day: %+v, reads=%v manifests=%+v err=%v", out, reads, store.attempts, err)
	}
}

func TestRoutingSamplesOverlappingRetention(t *testing.T) {
	krx := Scope{"kr", "KRX"}
	kis, nh := testSource("KIS", 4, krx), testSource("NH", 1, krx)
	old, recent := Job{krx, "005930", "2025-11-30"}, Job{krx, "005930", "2026-11-30"}
	nh.Evidence[krx] = Verification{"older fixture", "2025-01-01"}
	kis.read = func(_ context.Context, job Job) History {
		if job == old {
			return History{End: "outside_retention", Err: errors.New("outside KIS dated retention")}
		}
		return History{Bars: []marketminute.Bar{fixtureBar(job, "KIS")}}
	}
	nh.read = func(_ context.Context, job Job) History {
		return History{Bars: []marketminute.Bar{fixtureBar(job, "NH")}}
	}
	e := Environment{Calendar: testCalendar(t), Clock: &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}}
	store := &memoryStore{}
	out, err := e.Run(t.Context(), store, RunOptions{Jobs: []Job{old, recent}, Sources: []Source{kis, nh}, Batch: "fixture-backfill", CrossCheck: 1})
	if err != nil || out.Completed != 2 || len(out.Excluded) != 0 {
		t.Fatalf("overlapping dates: %+v / %v", out, err)
	}
	for _, m := range store.attempts {
		if m.Job == old && m.Source != "NH" {
			t.Fatalf("older day dispatched to %s", m.Source)
		}
	}
}

func TestInvalidNumericsLeaveRetryableManifest(t *testing.T) {
	krx := Scope{"kr", "KRX"}
	kis := testSource("KIS", 4, krx)
	bad, good := Job{krx, "005930", "2026-11-30"}, Job{krx, "005930", "2026-12-01"}
	kis.read = func(_ context.Context, job Job) History {
		bar := fixtureBar(job, "KIS")
		if job == bad {
			bar.Open = "-100"
		}
		return History{Bars: []marketminute.Bar{bar}}
	}
	e := Environment{Calendar: testCalendar(t), Clock: &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}}
	store := &memoryStore{}
	out, err := e.Run(t.Context(), store, RunOptions{Jobs: []Job{bad, good}, Sources: []Source{kis}, Batch: "fixture-backfill", CrossCheck: 1})
	if err != nil || out.Completed != 1 || out.Failed != 1 || store.attempts[0].Status != "error" || store.attempts[1].Status != "ok" {
		t.Fatalf("invalid numeric was not isolated: %+v / %v", out, err)
	}
}

type nhFixtureToken struct{}

func (nhFixtureToken) Token(context.Context) (string, error) { return "fixture", nil }
func (nhFixtureToken) Invalidate(string)                     {}

func TestNHBusinessErrorRemainsRetryable(t *testing.T) {
	krx := Scope{"kr", "KRX"}
	clock := &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}
	cal := testCalendar(t)
	for _, tc := range []struct{ body, status string }{
		{`{"rsp_cd":"99999","rsp_msg":"no data"}`, "error"},
		{`{"rsp_cd":"00000","rsp_msg":"invalid input"}`, "error"},
		{`{"rsp_cd":"00000","rsp_msg":"ok"}`, "error"},
		{`{"rsp_cd":"00000","rsp_msg":"no data"}`, "empty"},
		{`{"rsp_cd":"00000","Output_1":[]}`, "empty"},
	} {
		nh := &nhchart.Source{Enabled: true, Tokens: nhFixtureToken{}, Calendar: cal, Clock: clock.Now, MinuteTimeField: "time",
			HTTP: &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}}
		e := Environment{Calendar: cal, Clock: clock, Sleep: clock.Sleep}
		r, err := e.reader(Adapter(nh, 1, "NH_PERIOD_1M", "AS_RETURNED", "", map[Scope]Verification{krx: {}}))
		if err != nil {
			t.Fatal(err)
		}
		job := Job{krx, "005930", "2026-11-30"}
		m := r.manifest(t.Context(), job, "fixture-backfill")
		store := &memoryStore{}
		_ = store.Save(t.Context(), m)
		done, _ := store.Done(t.Context(), job)
		if m.Status != tc.status || done != (tc.status == "empty") {
			t.Errorf("%s produced status=%s done=%v; want status=%s", tc.body, m.Status, done, tc.status)
		}
	}
}

func TestRunKeepsUSAndCryptoCandles(t *testing.T) {
	for _, job := range []Job{
		{Scope{"us", "COMBINED"}, "AAPL", "2026-11-30"},
		upbitJob("KRW-BTC", "2026-11-30"),
	} {
		t.Run(job.Market, func(t *testing.T) {
			source := testSource("FIXTURE", 4, job.Scope)
			source.Evidence[job.Scope] = Verification{"fixture", job.Day}
			first, second := fixtureBar(job, source.Name), fixtureBar(job, source.Name)
			first.SessionSegment, second.SessionSegment = "", ""
			if job.Market == "us" {
				first.SessionSegment, second.SessionSegment = marketminute.SegmentUSPre, marketminute.SegmentUnknown
			}
			second.TimeUTC = second.TimeUTC.Add(time.Minute)
			want := []marketminute.Bar{first, second}
			source.read = func(context.Context, Job) History { return History{Bars: slices.Clone(want)} }
			env := Environment{Calendar: testCalendar(t), Clock: &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}}
			store := &memoryStore{}
			out, err := env.Run(t.Context(), store, RunOptions{Jobs: []Job{job}, Sources: []Source{source}, Batch: "fixture", CrossCheck: 1})
			for i := range want {
				want[i].Venue = job.Venue
			}
			if err != nil || out.Completed != 1 || len(out.Dropped) != 0 || !slices.Equal(written(t, store, job).Bars, want) {
				t.Fatalf("saved candles changed: summary=%+v err=%v attempts=%+v", out, err, store.attempts)
			}
		})
	}
}
