package krtradingflags

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

func kstTime(year int, month time.Month, day, hour, minute int) time.Time {
	return time.Date(year, month, day, hour, minute, 0, 0, kst.Zone)
}

func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

func TestKISMasterSourceSkipsOutsideWindowWithoutFetching(t *testing.T) {
	cases := []struct {
		name   string
		at     time.Time
		cursor string
		want   string
	}{
		{"saturday", kstTime(2026, 12, 19, 7, 30), `{"last_success_date":"2026-12-18"}`, "non_trading_day"},
		{"sunday", kstTime(2026, 12, 20, 7, 30), `{"last_success_date":"2026-12-18"}`, "non_trading_day"},
		{"before 07:00", kstTime(2026, 12, 21, 6, 59), `{"last_success_date":"2026-12-18"}`, "before_window"},
		{"after 07:59 completed", kstTime(2026, 12, 21, 8, 0), `{"last_success_date":"2026-12-21"}`, "after_window"},
		{"after the Naver window completed", kstTime(2026, 12, 21, 16, 30), `{"last_success_date":"2026-12-21"}`, "after_window"},
	}
	for _, tc := range cases {
		fetcher := fixtureFetcher(t)
		writer := newFakeWriter()
		source := NewKISMasterSource(fetcher, writer, fixedClock(tc.at), nil)
		previous := json.RawMessage(tc.cursor)
		cursor, summary, err := source.Poll(context.Background(), previous)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(cursor) != string(previous) {
			t.Fatalf("%s: cursor changed %s", tc.name, cursor)
		}
		skip, ok := summary.(SkipSummary)
		if !ok || skip.Skipped != tc.want || skip.Source != SourceKISMaster || skip.SkipReason() != tc.want {
			t.Fatalf("%s: summary %+v", tc.name, summary)
		}
		if len(fetcher.zipCalls) != 0 || writer.calls != 0 {
			t.Fatalf("%s: fetched %v writer %d", tc.name, fetcher.zipCalls, writer.calls)
		}
	}
}

func TestKISMasterSourceReportsMissedBaselineAfterWindow(t *testing.T) {
	cases := []struct {
		name   string
		at     time.Time
		cursor string
	}{
		{"08:00 missed", kstTime(2026, 12, 21, 8, 0), `{"last_success_date":"2026-12-18"}`},
		{"10:30 missed", kstTime(2026, 12, 21, 10, 30), `{"last_success_date":"2026-12-18"}`},
		{"08:00 never ran", kstTime(2026, 12, 21, 8, 0), `{}`},
	}
	for _, tc := range cases {
		fetcher := fixtureFetcher(t)
		writer := newFakeWriter()
		source := NewKISMasterSource(fetcher, writer, fixedClock(tc.at), nil)
		cursor, _, err := source.Poll(context.Background(), json.RawMessage(tc.cursor))
		var flagErr *Error
		if !errors.As(err, &flagErr) || flagErr.Reason != "baseline_missed" || flagErr.Code() != "baseline_missed" {
			t.Fatalf("%s: error %v", tc.name, err)
		}
		if cursor != nil || len(fetcher.zipCalls) != 0 || writer.calls != 0 {
			t.Fatalf("%s: cursor=%s fetches=%v writer=%d", tc.name, cursor, fetcher.zipCalls, writer.calls)
		}
	}
}

func TestKISMasterSourceRunsOncePerKSTDateInsideThe0700Hour(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	at := kstTime(2026, 12, 21, 7, 0)
	source := NewKISMasterSource(fetcher, writer, fixedClock(at), nil)
	cursor, summary, err := source.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 1 || len(fetcher.zipCalls) != 2 {
		t.Fatalf("writer=%d fetches=%v", writer.calls, fetcher.zipCalls)
	}
	result, ok := summary.(Summary)
	if !ok || result.Source != SourceKISMaster || result.Write == nil || result.Write.Written != 20 {
		t.Fatalf("summary %+v", summary)
	}
	var decoded sourceCursor
	if err := json.Unmarshal(cursor, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.LastSuccessDate != "2026-12-21" || decoded.LastSuccessAt != at.UTC().Format(time.RFC3339) {
		t.Fatalf("cursor %+v", decoded)
	}

	later := NewKISMasterSource(fetcher, writer, fixedClock(kstTime(2026, 12, 21, 7, 10)), nil)
	next, summary, err := later.Poll(context.Background(), cursor)
	if err != nil {
		t.Fatal(err)
	}
	if string(next) != string(cursor) {
		t.Fatalf("cursor changed %s", next)
	}
	skip, ok := summary.(SkipSummary)
	if !ok || skip.Skipped != "already_ran_today" {
		t.Fatalf("summary %+v", summary)
	}
	if writer.calls != 1 || len(fetcher.zipCalls) != 2 {
		t.Fatalf("second poll fetched %v writer %d", fetcher.zipCalls, writer.calls)
	}
}

func TestKISMasterSourceDoesNotCatchUpAfterTheWindow(t *testing.T) {
	// A missed 07:00 baseline must not run at 10:30: a later observed_at would
	// let the morning baseline replace the same day's Naver overlay. It is
	// reported as a visible baseline_missed failure instead.
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	source := NewKISMasterSource(fetcher, writer, fixedClock(kstTime(2026, 12, 21, 10, 30)), nil)
	cursor, _, err := source.Poll(context.Background(), json.RawMessage(`{"last_success_date":"2026-12-18"}`))
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Reason != "baseline_missed" {
		t.Fatalf("error %v", err)
	}
	if cursor != nil || writer.calls != 0 || len(fetcher.zipCalls) != 0 {
		t.Fatalf("cursor=%s writer=%d fetches=%v", cursor, writer.calls, fetcher.zipCalls)
	}
}

func TestKISMasterSourceRetriesAfterFailure(t *testing.T) {
	fetcher := fixtureFetcher(t)
	fetcher.zipErr = map[string]error{KOSPIZipName: httpError("timeout", "KIS master request timed out")}
	writer := newFakeWriter()
	source := NewKISMasterSource(fetcher, writer, fixedClock(kstTime(2026, 12, 21, 7, 5)), nil)
	cursor, _, err := source.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil || cursor != nil {
		t.Fatalf("cursor=%s err=%v", cursor, err)
	}
	if writer.calls != 0 {
		t.Fatalf("writer called %d times", writer.calls)
	}

	healthy := fixtureFetcher(t)
	retry := NewKISMasterSource(healthy, writer, fixedClock(kstTime(2026, 12, 21, 7, 10)), nil)
	next, summary, err := retry.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 1 || len(next) == 0 {
		t.Fatalf("retry summary %+v cursor %s", summary, next)
	}
	// The success cursor stops further provider calls on the same date.
	third := NewKISMasterSource(fixtureFetcher(t), writer, fixedClock(kstTime(2026, 12, 21, 7, 15)), nil)
	if _, summary, err := third.Poll(context.Background(), next); err != nil {
		t.Fatal(err)
	} else if skip, ok := summary.(SkipSummary); !ok || skip.Skipped != "already_ran_today" {
		t.Fatalf("post-success poll summary %+v", summary)
	}
	if writer.calls != 1 {
		t.Fatalf("post-success poll wrote: %d", writer.calls)
	}
}

type slowKISFetcher struct {
	inner   *fakeFetcher
	onFetch func()
}

func (s *slowKISFetcher) KISMasterZip(ctx context.Context, zipName string) ([]byte, error) {
	if s.onFetch != nil {
		s.onFetch()
	}
	return s.inner.KISMasterZip(ctx, zipName)
}

func (s *slowKISFetcher) NaverStatus(ctx context.Context, pageSize int) ([]byte, error) {
	return s.inner.NaverStatus(ctx, pageSize)
}

func TestKISMasterSourceKeepsPollStartReceiptTimeOnSlowDownload(t *testing.T) {
	start := kstTime(2026, 12, 21, 7, 5)
	now := start
	advanced := false
	fetcher := &slowKISFetcher{inner: fixtureFetcher(t), onFetch: func() {
		if !advanced {
			advanced = true
			now = now.Add(20 * time.Minute)
		}
	}}
	writer := newFakeWriter()
	source := NewKISMasterSource(fetcher, writer, func() time.Time { return now }, nil)
	cursor, _, err := source.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if writer.calls != 1 || len(writer.rows) != 20 {
		t.Fatalf("writer calls=%d rows=%d", writer.calls, len(writer.rows))
	}
	want := start.UTC()
	for _, row := range writer.rows {
		if !row.ObservedAt.Equal(want) {
			t.Fatalf("observed_at %v, want poll start %v", row.ObservedAt, want)
		}
	}
	var decoded sourceCursor
	if err := json.Unmarshal(cursor, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.LastSuccessDate != "2026-12-21" {
		t.Fatalf("cursor %+v", decoded)
	}
}

func TestNaverIntradaySourceWindow(t *testing.T) {
	cases := []struct {
		name     string
		at       time.Time
		wantRun  bool
		wantSkip string
	}{
		{"saturday", kstTime(2026, 12, 19, 10, 0), false, "non_trading_day"},
		{"before 09:00", kstTime(2026, 12, 21, 8, 59), false, "outside_window"},
		{"09:00", kstTime(2026, 12, 21, 9, 0), true, ""},
		{"15:59", kstTime(2026, 12, 21, 15, 59), true, ""},
		{"16:00", kstTime(2026, 12, 21, 16, 0), false, "outside_window"},
	}
	for _, tc := range cases {
		fetcher := fixtureFetcher(t)
		writer := newFakeWriter()
		source := NewNaverIntradaySource(fetcher, writer, 0, fixedClock(tc.at), nil)
		previous := json.RawMessage(`{"last_success_at":"2026-12-21T00:00:00Z"}`)
		cursor, summary, err := source.Poll(context.Background(), previous)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !tc.wantRun {
			skip, ok := summary.(SkipSummary)
			if !ok || skip.Skipped != tc.wantSkip || skip.Source != SourceNaverIntraday {
				t.Fatalf("%s: summary %+v", tc.name, summary)
			}
			if string(cursor) != string(previous) || len(fetcher.naverCalls) != 0 || writer.calls != 0 {
				t.Fatalf("%s: cursor=%s fetches=%v writer=%d", tc.name, cursor, fetcher.naverCalls, writer.calls)
			}
			continue
		}
		result, ok := summary.(Summary)
		if !ok || result.Source != SourceNaverIntraday || result.Write == nil || result.Write.Written != 15 {
			t.Fatalf("%s: summary %+v", tc.name, summary)
		}
		if len(fetcher.naverCalls) != 1 || fetcher.naverCalls[0] != DefaultNaverPageSize || writer.calls != 1 {
			t.Fatalf("%s: fetches=%v writer=%d", tc.name, fetcher.naverCalls, writer.calls)
		}
		var decoded sourceCursor
		if err := json.Unmarshal(cursor, &decoded); err != nil {
			t.Fatal(err)
		}
		if decoded.LastSuccessAt != tc.at.UTC().Format(time.RFC3339) {
			t.Fatalf("%s: cursor %+v", tc.name, decoded)
		}
	}
}

func TestNaverIntradaySourceUsesConfiguredPageSize(t *testing.T) {
	fetcher := fixtureFetcher(t)
	writer := newFakeWriter()
	source := NewNaverIntradaySource(fetcher, writer, 123, fixedClock(kstTime(2026, 12, 21, 10, 0)), nil)
	if _, _, err := source.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if len(fetcher.naverCalls) != 1 || fetcher.naverCalls[0] != 123 {
		t.Fatalf("page size calls %v", fetcher.naverCalls)
	}
}

func TestSourceRefusesInvalidCursor(t *testing.T) {
	source := NewNaverIntradaySource(fixtureFetcher(t), newFakeWriter(), 0, fixedClock(kstTime(2026, 12, 21, 10, 0)), nil)
	_, _, err := source.Poll(context.Background(), json.RawMessage(`[]`))
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Reason != "bad_cursor" {
		t.Fatalf("error %v", err)
	}
}
