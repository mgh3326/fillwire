package fnguide

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
)

type fakeUniverse struct {
	symbols  []string
	excluded int
	err      error
	calls    int
	limit    int
}

func (u *fakeUniverse) LoadUniverse(_ context.Context, limit int) ([]string, int, error) {
	u.calls++
	u.limit = limit
	return u.symbols, u.excluded, u.err
}

func sourceContext() context.Context {
	slot := time.Date(2026, 11, 25, 16, 40, 0, 0, kst.Zone)
	return eventscheduler.WithScheduledSlot(context.Background(), slot)
}

func TestSourceNextPollIsWeekday1640KST(t *testing.T) {
	source := &Source{}
	before := time.Date(2026, 11, 25, 16, 39, 0, 0, kst.Zone)
	if got := source.NextPoll(before); got.Format(time.RFC3339) != "2026-11-25T16:40:00+09:00" {
		t.Fatalf("before slot %s", got.Format(time.RFC3339))
	}
	after := time.Date(2026, 11, 25, 16, 40, 0, 0, kst.Zone)
	if got := source.NextPoll(after); got.Format(time.RFC3339) != "2026-11-26T16:40:00+09:00" {
		t.Fatalf("at slot %s", got.Format(time.RFC3339))
	}
	saturday := time.Date(2026, 11, 28, 12, 0, 0, 0, kst.Zone)
	if got := source.NextPoll(saturday); got.Format(time.RFC3339) != "2026-11-30T16:40:00+09:00" {
		t.Fatalf("weekend %s", got.Format(time.RFC3339))
	}
}

func TestSourceRecoveryWindowCoversPacedUniverseSweep(t *testing.T) {
	recoverable, ok := any(&Source{}).(interface{ RecoveryWindow() time.Duration })
	if !ok {
		t.Fatal("source does not expose a same-day recovery window")
	}
	if got := recoverable.RecoveryWindow(); got < 6*time.Hour {
		t.Fatalf("recovery window=%s", got)
	}
}

func TestSourceWriteModeDoesNotCompleteWhenSomePagesFail(t *testing.T) {
	body := loadFixture(t, "005930_consensus.html")
	fetcher := fetcherFunc(func(_ context.Context, _ string, symbol string) (FetchResult, error) {
		if symbol == "724901" {
			return FetchResult{}, &FetchError{Kind: "http_4xx", Status: 404}
		}
		url, _ := BuildURL("Consensus", symbol)
		return FetchResult{URL: url, Text: body, FetchedAt: testFetched}, nil
	})
	writer := &fakeWriter{outcomes: []WriteOutcome{{Inserted: true}, {Inserted: true}}}
	newSource := func(write bool) *Source {
		return &Source{
			Store: &fakeUniverse{symbols: []string{"724900", "724901"}}, Fetcher: fetcher, Writer: writer, Write: write, Pages: []string{"Consensus"},
			Now: func() time.Time { return time.Date(2026, 11, 25, 16, 40, 0, 0, kst.Zone) },
		}
	}

	_, summaryValue, err := newSource(false).Poll(sourceContext(), nil)
	if err != nil {
		t.Fatalf("dry-run partial failure err=%v", err)
	}
	if summary := summaryValue.(Summary); summary.FailureCount != 1 || summary.ParsedPages != 1 {
		t.Fatalf("dry-run summary %#v", summary)
	}

	_, summaryValue, err = newSource(true).Poll(sourceContext(), nil)
	if err == nil {
		t.Fatal("write mode completed with a missing page")
	}
	summary, ok := summaryValue.(Summary)
	if !ok || summary.FailureCount != 1 || summary.ParsedPages != 1 {
		t.Fatalf("write summary %#v err=%v", summaryValue, err)
	}
}

func TestSourceDryRunFetchesButNeverWrites(t *testing.T) {
	body := loadFixture(t, "005930_consensus.html")
	universe := &fakeUniverse{symbols: []string{"724900"}, excluded: 2}
	fetcher := &fakeFetcher{body: body}
	writer := &fakeWriter{}
	source := &Source{
		Store: universe, Fetcher: fetcher, Writer: writer, Write: false, Pages: []string{"Consensus"},
		Now: func() time.Time { return time.Date(2026, 11, 25, 16, 40, 0, 0, kst.Zone) },
	}
	_, summaryValue, err := source.Poll(sourceContext(), nil)
	if err != nil {
		t.Fatal(err)
	}
	summary, ok := summaryValue.(Summary)
	if !ok {
		t.Fatalf("summary type %T", summaryValue)
	}
	if writer.calls != 0 {
		t.Fatalf("dry-run wrote %d pages", writer.calls)
	}
	if fetcher.calls.Load() != 1 || universe.calls != 1 {
		t.Fatalf("fetch=%d universe=%d", fetcher.calls.Load(), universe.calls)
	}
	if summary.Mode != "dry-run" || summary.ParsedPages != 1 || summary.UniverseExcludedNonNumeric != 2 || summary.ObservedDate != "2026-11-25" {
		t.Fatalf("summary %#v", summary)
	}
}

func TestSourceWriteUsesRetryingSink(t *testing.T) {
	body := loadFixture(t, "005930_consensus.html")
	universe := &fakeUniverse{symbols: []string{"724900"}}
	fetcher := &fakeFetcher{body: body}
	writer := &fakeWriter{outcomes: []WriteOutcome{{Inserted: true, EstimateRows: 15, ReportRows: 1}}}
	source := &Source{
		Store: universe, Fetcher: fetcher, Writer: writer, Write: true, Pages: []string{"Consensus"},
		Now: func() time.Time { return time.Date(2026, 11, 25, 16, 40, 0, 0, kst.Zone) },
	}
	_, summaryValue, err := source.Poll(sourceContext(), nil)
	if err != nil {
		t.Fatal(err)
	}
	summary := summaryValue.(Summary)
	if writer.calls != 1 || summary.Mode != "write" || summary.WrittenPages != 1 || summary.EstimateRows != 15 || summary.ReportRows != 1 {
		t.Fatalf("calls=%d summary=%#v", writer.calls, summary)
	}
}

func TestSourceRefusesMissingPiecesBeforeProviderRequest(t *testing.T) {
	universe := &fakeUniverse{symbols: []string{"724900"}}
	fetcher := &fakeFetcher{body: loadFixture(t, "005930_consensus.html")}
	source := &Source{Store: universe, Fetcher: fetcher, Write: true, Pages: []string{"Consensus"}}
	if _, _, err := source.Poll(sourceContext(), nil); err == nil {
		t.Fatal("accepted missing writer")
	}
	if fetcher.calls.Load() != 0 || universe.calls != 0 {
		t.Fatalf("touched dependencies fetch=%d universe=%d", fetcher.calls.Load(), universe.calls)
	}
	if _, _, err := (&Source{Store: universe, Fetcher: fetcher}).Poll(context.Background(), nil); err == nil {
		t.Fatal("accepted missing scheduler slot")
	}
}

func TestSourceUniverseFailureAndNothingParsedAreClosedFailures(t *testing.T) {
	fetcher := &fakeFetcher{err: &FetchError{Kind: "http_4xx", Status: 404}}
	universe := &fakeUniverse{symbols: []string{"724900"}}
	source := &Source{Store: universe, Fetcher: fetcher, Pages: []string{"Consensus"}}
	_, summaryValue, err := source.Poll(sourceContext(), nil)
	if err == nil {
		t.Fatal("nothing parsed succeeded")
	}
	summary := summaryValue.(Summary)
	if summary.FailureCount != 1 || summary.ParsedPages != 0 {
		t.Fatalf("summary %#v", summary)
	}

	universe.err = errors.New("read failed")
	_, _, err = source.Poll(sourceContext(), nil)
	if err == nil || err.Error() != "fnguide: universe read failed" {
		t.Fatalf("universe err=%v", err)
	}
}

type checkpointWriter struct {
	completed map[PageKey]struct{}
	err       error
}

func (w *checkpointWriter) LoadCompletedPages(_ context.Context, observed time.Time) (map[PageKey]struct{}, error) {
	if !observed.Equal(testObserved) {
		return nil, errors.New("unexpected observation date")
	}
	return w.completed, w.err
}

func (w *checkpointWriter) WritePage(_ context.Context, page ParsedPage) (WriteOutcome, error) {
	w.completed[PageKey{Symbol: page.Symbol, Page: page.Page}] = struct{}{}
	return WriteOutcome{Inserted: true}, nil
}

func TestSourceRetryFetchesOnlyMissingPageDayKeys(t *testing.T) {
	bodies := map[string]string{
		"724900": loadFixture(t, "005930_consensus.html"),
		"724901": loadFixture(t, "000660_consensus.html"),
	}
	writer := &checkpointWriter{completed: map[PageKey]struct{}{}}
	attempt := 1
	source := &Source{
		Store: &fakeUniverse{symbols: []string{"724900", "724901"}},
		Pages: []string{"Consensus"}, Write: true, Writer: writer,
		Now: func() time.Time { return testObserved },
		Fetcher: fetcherFunc(func(_ context.Context, page, symbol string) (FetchResult, error) {
			if (symbol == "724901" && attempt == 1) || (symbol == "724900" && attempt > 1) || attempt > 2 {
				return FetchResult{}, context.DeadlineExceeded
			}
			url, _ := BuildURL(page, symbol)
			return FetchResult{URL: url, Text: bodies[symbol], FetchedAt: testFetched}, nil
		}),
	}
	if _, _, err := source.Poll(sourceContext(), nil); err == nil {
		t.Fatal("first attempt completed with a missing page")
	}
	for attempt = 2; attempt <= 3; attempt++ {
		_, raw, err := source.Poll(sourceContext(), nil)
		if err != nil {
			t.Fatalf("attempt %d returned %v", attempt, err)
		}
		summary := raw.(Summary)
		if summary.ExistingDailyKeys != attempt-1 || summary.WrittenPages != 3-attempt || summary.FailureCount != 0 {
			t.Fatalf("attempt %d: %+v", attempt, summary)
		}
	}
	writer.err = errors.New("checkpoint read failed")
	if _, _, err := source.Poll(sourceContext(), nil); err != (sourceError{code: "completed_pages_read_failed"}) {
		t.Fatalf("checkpoint read error = %v", err)
	}
}
