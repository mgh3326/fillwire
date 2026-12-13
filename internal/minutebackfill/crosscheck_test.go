package minutebackfill

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// minuteBar is a bar at hour:minute KST, labelled by the fixture calendar.
func minuteBar(t *testing.T, job Job, source string, hour, minute int) marketminute.Bar {
	t.Helper()
	item, err := job.item("")
	if err != nil {
		t.Fatal(err)
	}
	at := item.From.Add(time.Duration(hour)*time.Hour + time.Duration(minute)*time.Minute).UTC()
	return marketminute.Bar{TimeUTC: at, SessionDate: marketminute.SessionDate(job.Market, at),
		SessionSegment: testCalendar(t).Segment(job.Market, item.Venue, at), Symbol: job.Symbol, Venue: item.Venue,
		Source: source, Open: "100", High: "103", Low: "99", Close: "102", Volume: "10"}
}

// kisDay is the KRX day of the hk 8905 run: 380 regular minutes 09:00-15:19
// and the 15:30 single-price bar.
func kisDay(t *testing.T, job Job, source string) []marketminute.Bar {
	t.Helper()
	var bars []marketminute.Bar
	for minute := range 380 {
		bars = append(bars, minuteBar(t, job, source, 9, minute))
	}
	return append(bars, minuteBar(t, job, source, 15, 30))
}

// kiwoomDay is kisDay plus the one bar only Kiwoom returns, stamped 15:35.
func kiwoomDay(t *testing.T, job Job) []marketminute.Bar {
	t.Helper()
	return append(kisDay(t, job, "KIWOOM"), minuteBar(t, job, "KIWOOM", 15, 35))
}

type pair struct{ kis, kiwoom Source }

// incidentPair serves KIS inside its retention only, and Kiwoom everywhere.
func incidentPair(t *testing.T) pair {
	t.Helper()
	krx := Scope{"kr", "KRX"}
	kis, kiwoom := testSource("KIS", 4, krx), testSource("KIWOOM", 1, krx)
	kiwoom.Evidence[krx] = Verification{"fixture", "2025-12-01"}
	kis.read = func(_ context.Context, job Job) History { return History{Bars: kisDay(t, job, "KIS")} }
	kiwoom.read = func(_ context.Context, job Job) History { return History{Bars: kiwoomDay(t, job)} }
	return pair{kis, kiwoom}
}

func (p pair) run(t *testing.T, store *memoryStore, opts RunOptions) Summary {
	t.Helper()
	e := Environment{Calendar: testCalendar(t), Clock: &fakeClock{at: time.Date(2026, 12, 13, 13, 0, 0, 0, kst.Zone)}}
	opts.Sources, opts.Batch, opts.CrossCheck = []Source{p.kis, p.kiwoom}, "fixture-backfill", 1
	out, err := e.Run(t.Context(), store, opts)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// written is the manifest row that stored job's bars, or recorded its failure.
func written(t *testing.T, store *memoryStore, job Job) Manifest {
	t.Helper()
	i := slices.IndexFunc(store.attempts, func(m Manifest) bool { return m.Job == job && m.ComparedWith == "" && m.CrossCheckedWith == "" })
	if i < 0 {
		t.Fatalf("no manifest for %v", job)
	}
	return store.attempts[i]
}

func regularRows(bars []marketminute.Bar) [][7]string {
	var rows [][7]string
	for _, b := range bars {
		if b.SessionSegment == marketminute.SegmentKRXRegular {
			rows = append(rows, [7]string{b.TimeUTC.Format(time.RFC3339), b.SessionSegment, b.Open, b.High, b.Low, b.Close, b.Volume})
		}
	}
	return rows
}

func TestExtraKiwoomCloseBarPassesCrossCheck(t *testing.T) {
	krx := Scope{"kr", "KRX"}
	first, second := Job{krx, "000100", "2025-12-15"}, Job{krx, "005930", "2025-12-15"}
	p := incidentPair(t)
	store := &memoryStore{}
	out := p.run(t, store, RunOptions{Jobs: []Job{first, second}})
	if out.Completed != 2 || len(out.Excluded) != 0 {
		t.Fatalf("run: %+v", out)
	}
	var fromKiwoom int
	for _, job := range []Job{first, second} {
		m := written(t, store, job)
		if m.Status != "ok" || !slices.Equal(regularRows(m.Bars), regularRows(kisDay(t, job, "KIS"))) {
			t.Fatalf("regular rows of %v from %s: status=%s coverage=%v", job, m.Source, m.Status, m.Coverage())
		}
		if m.Source == "KIWOOM" {
			fromKiwoom++
			if c := m.Coverage(); c["KRX_REGULAR"] != 380 || c["UNKNOWN"] != 2 || len(m.Bars) != 382 {
				t.Fatalf("Kiwoom coverage: %v", c)
			}
		}
	}
	if fromKiwoom == 0 {
		t.Fatal("Kiwoom stored no job")
	}
}

var (
	kiwoomKRX = SourceVenue{"KIWOOM", Scope{"kr", "KRX"}}
	retained  = Job{Scope{"kr", "KRX"}, "000100", "2025-12-15"}
	expired   = Job{Scope{"kr", "KRX"}, "000100", "2025-12-01"}
	expired2  = Job{Scope{"kr", "KRX"}, "000100", "2025-12-02"}
)

// drop and set return bars with the minute at hour:minute KST removed or its
// close changed.
func drop(bars []marketminute.Bar, hour, minute int) []marketminute.Bar {
	return slices.DeleteFunc(slices.Clone(bars), func(b marketminute.Bar) bool { return atKST(b, hour, minute) })
}

func set(bars []marketminute.Bar, hour, minute int) []marketminute.Bar {
	out := slices.Clone(bars)
	for i := range out {
		if atKST(out[i], hour, minute) {
			out[i].Close = "101"
		}
	}
	return out
}

func atKST(b marketminute.Bar, hour, minute int) bool {
	at := b.TimeUTC.In(kst.Zone)
	return at.Hour() == hour && at.Minute() == minute
}

func TestCompareSessionMinutes(t *testing.T) {
	krx, nxt := Job{Scope{"kr", "KRX"}, "000100", "2025-12-15"}, Job{Scope{"kr", "NXT"}, "000100", "2025-12-15"}
	day := kisDay(t, krx, "KIS")
	after := append(slices.Clone(day), minuteBar(t, krx, "KIS", 16, 0), minuteBar(t, krx, "KIS", 16, 1))
	nxtDay := []marketminute.Bar{minuteBar(t, nxt, "KIS", 8, 0), minuteBar(t, nxt, "KIS", 9, 0), minuteBar(t, nxt, "KIS", 15, 40)}
	for _, tc := range []struct {
		name, venue string
		want, got   []marketminute.Bar
		reason      string
	}{
		{"extra 15:35", "KRX", day, kiwoomDay(t, krx), ""},
		{"no 15:30 at candidate", "KRX", day, drop(day, 15, 30), ""},
		{"15:30 differs", "KRX", day, set(day, 15, 30), ""},
		{"regular OHLCV differs", "KRX", day, set(kiwoomDay(t, krx), 10, 0), "ohlcv_mismatch"},
		{"regular minute missing", "KRX", day, drop(kiwoomDay(t, krx), 10, 0), "minute_set_mismatch"},
		{"last regular minute missing", "KRX", day, drop(kiwoomDay(t, krx), 15, 19), "minute_count_mismatch"},
		{"extra regular minute", "KRX", drop(day, 15, 19), kiwoomDay(t, krx), "minute_count_mismatch"},
		{"after matches", "KRX", after, after, ""},
		{"after OHLCV differs", "KRX", after, set(after, 16, 0), "ohlcv_mismatch"},
		{"after missing", "KRX", after, day, "minute_count_mismatch"},
		{"after only at candidate", "KRX", day, after, ""},
		{"NXT matches", "NXT", nxtDay, nxtDay, ""},
		{"NXT pre differs", "NXT", nxtDay, set(nxtDay, 8, 0), "ohlcv_mismatch"},
		{"NXT post missing", "NXT", nxtDay, drop(nxtDay, 15, 40), "minute_count_mismatch"},
	} {
		reason, _ := compare(tc.venue, tc.want, tc.got)
		if got, _, _ := strings.Cut(reason, " "); got != tc.reason {
			t.Errorf("%s: %q, want %q", tc.name, reason, tc.reason)
		}
	}
}

func TestRealKiwoomMismatchStillExcludes(t *testing.T) {
	for _, bars := range []func([]marketminute.Bar) []marketminute.Bar{
		func(b []marketminute.Bar) []marketminute.Bar { return set(b, 10, 0) },
		func(b []marketminute.Bar) []marketminute.Bar { return drop(b, 10, 0) },
	} {
		p := incidentPair(t)
		p.kiwoom.read = func(_ context.Context, job Job) History { return History{Bars: bars(kiwoomDay(t, job))} }
		store := &memoryStore{}
		out := p.run(t, store, RunOptions{Jobs: []Job{retained, expired}})
		if out.Excluded[kiwoomKRX] == "" || written(t, store, retained).Source != "KIS" ||
			written(t, store, expired).Reason != "no_admitted_source" {
			t.Fatalf("mismatch must exclude: %+v", out)
		}
		if checked, _ := store.CrossChecks(t.Context()); checked[kiwoomKRX] {
			t.Fatal("a mismatch recorded a pass")
		}
	}
}

// excludedByIncident is the store after the hk 8905 run: KIS filled the day it
// serves, Kiwoom is excluded and an older day has no source.
func excludedByIncident() *memoryStore {
	return &memoryStore{attempts: []Manifest{
		{Job: retained, Source: "KIWOOM", Status: "error", Reason: "minute_count_mismatch reference=381 candidate=382", ComparedWith: "KIS"},
		{Job: retained, Source: "KIS", Status: "ok"},
		{Job: expired, Source: "NONE", Status: "error", Reason: "no_admitted_source"},
	}}
}

func TestRecheckReadmitsExcludedSource(t *testing.T) {
	p, store := incidentPair(t), excludedByIncident()
	jobs := []Job{retained, expired}

	// Without the flag the exclusion stands: no silent re-admission.
	out := p.run(t, store, RunOptions{Jobs: jobs})
	if out.Excluded[kiwoomKRX] == "" || out.Failed != 1 || out.Completed != 0 {
		t.Fatalf("plain run: %+v", out)
	}

	// The completed day is the only one KIS serves, and it is the sample.
	before := len(store.attempts)
	out = p.run(t, store, RunOptions{Jobs: jobs, Recheck: []SourceVenue{kiwoomKRX}})
	if len(out.Excluded) != 0 || out.Skipped != 1 || out.Completed != 1 {
		t.Fatalf("recheck: %+v", out)
	}
	record := store.attempts[before]
	if record.Job != retained || record.Status != "error" || record.Reason != "cross_check_passed" ||
		record.CrossCheckedWith != "KIS" || record.ComparedWith != "" || len(store.attempts) != before+2 {
		t.Fatalf("pass record: %+v", record)
	}
	if m := store.attempts[before+1]; m.Job != expired || m.Source != "KIWOOM" || m.Status != "ok" {
		t.Fatalf("expired day: %+v", m)
	}

	// The recorded pass outlives the run.
	out = p.run(t, store, RunOptions{Jobs: []Job{expired2}})
	if len(out.Excluded) != 0 || out.Completed != 1 || written(t, store, expired2).Source != "KIWOOM" {
		t.Fatalf("run after recheck: %+v", out)
	}
}

func TestRecheckKeepsExclusion(t *testing.T) {
	recheck := []SourceVenue{kiwoomKRX}
	// Still different: the exclusion is recorded again.
	p, store := incidentPair(t), excludedByIncident()
	p.kiwoom.read = func(_ context.Context, job Job) History { return History{Bars: set(kiwoomDay(t, job), 10, 0)} }
	out := p.run(t, store, RunOptions{Jobs: []Job{retained, expired}, Recheck: recheck})
	if !strings.HasPrefix(out.Excluded[kiwoomKRX], "ohlcv_mismatch") || out.Completed != 0 {
		t.Fatalf("failed recheck: %+v", out)
	}
	if checked, _ := store.CrossChecks(t.Context()); checked[kiwoomKRX] {
		t.Fatal("failed recheck recorded a pass")
	}

	// Nothing to compare: neither the stored mismatch nor an earlier pass admits.
	p = incidentPair(t)
	store = &memoryStore{attempts: []Manifest{{Job: retained, Source: "KIWOOM", CrossCheckedWith: "KIS", Status: "error"}}}
	out = p.run(t, store, RunOptions{Jobs: []Job{expired}, Recheck: recheck})
	if out.Excluded[kiwoomKRX] != "recheck found no day to compare with KIS" || out.Completed != 0 {
		t.Fatalf("recheck without a sample: %+v", out)
	}
}

func TestExpiredDayNeedsAPassedCrossCheck(t *testing.T) {
	// Never compared: the error stays.
	p, store := incidentPair(t), &memoryStore{}
	out := p.run(t, store, RunOptions{Jobs: []Job{expired}})
	if out.Excluded[kiwoomKRX] != "no successful cross-check with KIS" || out.Failed != 1 ||
		written(t, store, expired).Reason != "no_admitted_source" {
		t.Fatalf("unchecked: %+v", out)
	}

	// A pass on another day of this run admits it.
	p, store = incidentPair(t), &memoryStore{}
	out = p.run(t, store, RunOptions{Jobs: []Job{expired, retained}})
	if len(out.Excluded) != 0 || out.Completed != 2 || written(t, store, expired).Source != "KIWOOM" {
		t.Fatalf("checked in this run: %+v", out)
	}

	// So does a pass recorded by an earlier run.
	out = p.run(t, store, RunOptions{Jobs: []Job{expired2}})
	if out.Completed != 1 || written(t, store, expired2).Source != "KIWOOM" {
		t.Fatalf("checked earlier: %+v", out)
	}

	// Kiwoom's own verified depth still applies.
	old := Job{Scope{"kr", "KRX"}, "000100", "2025-11-03"}
	out = p.run(t, store, RunOptions{Jobs: []Job{old}})
	if out.Failed != 1 || written(t, store, old).Reason != "no_admitted_source" {
		t.Fatalf("unverified depth: %+v", out)
	}
}

func TestSampleWithoutSessionMinutesRecordsNoPass(t *testing.T) {
	p, store := incidentPair(t), &memoryStore{}
	outside := func(source string) func(context.Context, Job) History {
		return func(_ context.Context, job Job) History {
			return History{Bars: []marketminute.Bar{minuteBar(t, job, source, 15, 30)}}
		}
	}
	p.kis.read, p.kiwoom.read = outside("KIS"), outside("KIWOOM")
	out := p.run(t, store, RunOptions{Jobs: []Job{retained, expired}})
	if out.Excluded[kiwoomKRX] != "sample has no comparable bars" ||
		written(t, store, expired).Reason != "no_admitted_source" {
		t.Fatalf("run: %+v", out)
	}
	if checked, _ := store.CrossChecks(t.Context()); len(checked) != 0 {
		t.Fatalf("recorded a comparison: %v", checked)
	}
}
