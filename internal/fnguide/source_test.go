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
